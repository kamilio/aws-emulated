use super::*;

pub(super) fn account(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let current: Option<String> = db
        .query_row(
            "SELECT status FROM resource_group_settings WHERE account=?1 AND region=?2",
            params![ctx.account, ctx.region],
            |r| r.get(0),
        )
        .optional()?;
    let mut status = current.unwrap_or_else(|| "INACTIVE".into());
    if action == "UpdateAccountSettings" {
        if let Some(value) = input.get("GroupLifecycleEventsDesiredStatus") {
            status = value
                .as_str()
                .filter(|s| matches!(*s, "ACTIVE" | "INACTIVE"))
                .ok_or_else(|| bad("GroupLifecycleEventsDesiredStatus must be ACTIVE or INACTIVE"))?
                .to_owned();
            if status == "ACTIVE" && !cfg!(feature = "eventbridge") {
                return Err(Error::unsupported(
                    "Group lifecycle events require local EventBridge",
                ));
            }
            db.execute(
                "INSERT INTO resource_group_settings(account,region,status) VALUES(?1,?2,?3) ON CONFLICT(account,region) DO UPDATE SET status=excluded.status",
                params![ctx.account, ctx.region, status],
            )?;
        }
    }
    if status == "ACTIVE" && !cfg!(feature = "eventbridge") {
        return Ok(
            json!({"AccountSettings":{"GroupLifecycleEventsDesiredStatus":status,"GroupLifecycleEventsStatus":"ERROR","GroupLifecycleEventsStatusMessage":"The local EventBridge module is disabled"}}),
        );
    }
    Ok(
        json!({"AccountSettings":{"GroupLifecycleEventsDesiredStatus":status,"GroupLifecycleEventsStatus":status}}),
    )
}

pub(super) fn record(doc: &mut Value, action: &str, succeeded: &[String], failed: &[Value]) {
    if !doc["groupingStatuses"].is_object() {
        doc["groupingStatuses"] = json!({});
    }
    let now = chrono::Utc::now().timestamp_millis() as f64 / 1000.0;
    for arn in succeeded {
        doc["groupingStatuses"][arn] =
            json!({"ResourceArn":arn,"Action":action,"Status":"SUCCESS","UpdatedAt":now});
    }
    for failure in failed {
        let arn = failure["ResourceArn"].as_str().expect("validated ARN");
        doc["groupingStatuses"][arn] = json!({"ResourceArn":arn,"Action":action,"Status":"FAILED","ErrorCode":failure["ErrorCode"],"ErrorMessage":failure["ErrorMessage"],"UpdatedAt":now});
    }
}

pub(super) fn statuses(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    text(input, "Group")?;
    let doc = selected(db, ctx, input)?;
    let filters = input.get("Filters").cloned().unwrap_or(json!([]));
    let filters = filters
        .as_array()
        .ok_or_else(|| bad("Filters must be a list"))?;
    for filter in filters {
        let name = text(filter, "Name")?;
        if !matches!(name, "status" | "resource-arn") {
            return Err(bad(
                "Grouping status filters must use status or resource-arn",
            ));
        }
        let values = filter["Values"]
            .as_array()
            .filter(|v| (1..=10).contains(&v.len()))
            .ok_or_else(|| bad("Filter Values must contain one to ten strings"))?;
        for value in values {
            let value = value
                .as_str()
                .filter(|v| !v.is_empty())
                .ok_or_else(|| bad("Filter values must be nonempty strings"))?;
            if name == "status"
                && !matches!(value, "SUCCESS" | "FAILED" | "IN_PROGRESS" | "SKIPPED")
            {
                return Err(bad("Invalid grouping status"));
            }
        }
    }
    let mut rows: Vec<Value> = doc["groupingStatuses"]
        .as_object()
        .into_iter()
        .flat_map(|statuses| statuses.values().cloned())
        .collect();
    // Existing groups predate status history. Their stored members prove a
    // successful grouping, but do not provide a historical timestamp.
    for arn in doc["members"].as_array().into_iter().flatten() {
        if !rows.iter().any(|row| row["ResourceArn"] == *arn) {
            rows.push(json!({"ResourceArn":arn,"Action":"GROUP","Status":"SUCCESS"}));
        }
    }
    rows.retain(|row| {
        filters.iter().all(|filter| {
            let field = if filter["Name"] == "status" {
                "Status"
            } else {
                "ResourceArn"
            };
            filter["Values"].as_array().unwrap().contains(&row[field])
        })
    });
    rows.sort_by(|a, b| a["ResourceArn"].as_str().cmp(&b["ResourceArn"].as_str()));
    let scope = json!(["grouping-statuses", doc["generation"], filters]).to_string();
    let mut result = query::response(
        query::page(db, ctx, &scope, input, rows)?,
        "GroupingStatuses",
    );
    result["Group"] = doc["Group"]["GroupArn"].clone();
    Ok(result)
}
