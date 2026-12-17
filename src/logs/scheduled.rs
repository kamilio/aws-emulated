//! Durable scheduled Logs Insights query definitions and execution history.
use super::*;
mod delivery;
pub(super) mod managed;
pub(super) mod runtime;

fn invalid(message: impl Into<String>) -> Error {
    Error::new("ValidationException", message)
}
fn missing() -> Error {
    Error::new(
        "ResourceNotFoundException",
        "Scheduled query does not exist",
    )
}
fn string<'a>(
    value: &'a Value,
    key: &str,
    minimum: usize,
    maximum: usize,
) -> Result<&'a str, Error> {
    value[key]
        .as_str()
        .filter(|text| (minimum..=maximum).contains(&text.chars().count()))
        .ok_or_else(|| {
            invalid(format!(
                "{key} must contain {minimum} to {maximum} characters"
            ))
        })
}
fn integer(value: &Value, key: &str) -> Result<i64, Error> {
    value[key]
        .as_i64()
        .filter(|number| *number >= 0)
        .ok_or_else(|| invalid(format!("{key} must be a nonnegative integer")))
}
fn one_of(value: &Value, key: &str, choices: &[&str]) -> Result<(), Error> {
    if value
        .get(key)
        .is_some_and(|value| value.as_str().is_none_or(|text| !choices.contains(&text)))
    {
        return Err(invalid(format!("Invalid {key}")));
    }
    Ok(())
}
fn role(value: &str) -> Result<(), Error> {
    let parts = value.splitn(6, ':').collect::<Vec<_>>();
    if parts.len() != 6
        || parts[0] != "arn"
        || !matches!(parts[1], "aws" | "aws-cn" | "aws-us-gov")
        || parts[2] != "iam"
        || !parts[3].is_empty()
        || parts[4].len() != 12
        || !parts[4].bytes().all(|b| b.is_ascii_digit())
        || !parts[5].starts_with("role/")
        || parts[5].len() <= 5
    {
        return Err(invalid("executionRoleArn must be an IAM role ARN"));
    }
    Ok(())
}
fn load(db: &Connection, ctx: &Context, identifier: &str) -> Result<(String, Value), Error> {
    if identifier.is_empty() || identifier.chars().count() > 300 {
        return Err(invalid("Invalid scheduled query identifier"));
    }
    let row = db.query_row("SELECT id,document FROM logs_scheduled_queries WHERE account=?1 AND region=?2 AND (name=?3 OR json_extract(document,'$.scheduledQueryArn')=?3)",
        params![ctx.account,ctx.region,identifier], |row| Ok((row.get::<_,String>(0)?,row.get::<_,String>(1)?)))
        .optional()?.ok_or_else(missing)?;
    Ok((row.0, serde_json::from_str(&row.1)?))
}
fn public(mut document: Value) -> Value {
    document.as_object_mut().expect("scheduled query").retain(|key, _| key != "tags" && !key.starts_with("_logAlarm"));
    document
}

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    match action {
        "CreateScheduledQuery" | "UpdateScheduledQuery" => put(db, ctx, action, input, None),
        "GetScheduledQuery" => Ok(public(
            load(db, ctx, string(input, "identifier", 1, 300)?)?.1,
        )),
        "DeleteScheduledQuery" => {
            let (id, document) = load(db, ctx, string(input, "identifier", 1, 300)?)?;
            managed::customer_edit(&document)?;
            db.execute("DELETE FROM logs_scheduled_queries WHERE id=?1", [id])?;
            Ok(json!({}))
        }
        "ListScheduledQueries" => list(db, ctx, input),
        "GetScheduledQueryHistory" => history(db, ctx, input),
        "TagResource" | "UntagResource" | "ListTagsForResource" => tags(db, ctx, action, input),
        _ => Err(Error::unsupported(action)),
    }
}
fn put(db: &Connection, ctx: &Context, action: &str, input: &Value, managed: Option<(&str, &str)>) -> Result<Value, Error> {
    let create = action == "CreateScheduledQuery";
    let clock = now();
    let (id, mut document) = if create {
        let name = string(input, "name", 1, 300)?;
        if name.chars().any(char::is_control) {
            return Err(invalid("name cannot contain control characters"));
        }
        if db.query_row("SELECT EXISTS(SELECT 1 FROM logs_scheduled_queries WHERE account=?1 AND region=?2 AND name=?3)",params![ctx.account,ctx.region,name],|row|row.get::<_,bool>(0))? {
            return Err(Error::new("ConflictException","A scheduled query with this name already exists"));
        }
        let id = uuid::Uuid::new_v4().to_string();
        let arn = format!(
            "arn:{}:logs:{}:{}:scheduled-query:{id}",
            ctx.partition(),
            ctx.region,
            ctx.account
        );
        (
            id,
            json!({"scheduledQueryArn":arn,"name":name,"state":"ENABLED","scheduleType":"CUSTOMER_MANAGED","timezone":"UTC","startTimeOffset":3600,"endTimeOffset":0,"creationTime":clock,"tags":{}}),
        )
    } else {
        load(db, ctx, string(input, "identifier", 1, 300)?)?
    };
    if let Some((alarm, aggregation)) = managed {
        document["scheduleType"] = json!("AWS_MANAGED");
        document["_logAlarmName"] = json!(alarm);
        document["_logAlarmAggregation"] = json!(aggregation);
        document["_logAlarmScheduleStart"] = json!(clock);
        if input.get("logGroupIdentifiers").is_none() {
            document.as_object_mut().expect("scheduled query").remove("logGroupIdentifiers");
        }
    } else {
        managed::customer_edit(&document)?;
    }
    for key in [
        "queryLanguage",
        "queryString",
        "scheduleExpression",
        "executionRoleArn",
    ] {
        string(
            input,
            key,
            if key == "queryString" { 0 } else { 1 },
            match key {
                "queryString" => 10000,
                "scheduleExpression" => 256,
                _ => 2048,
            },
        )?;
    }
    for (key, value) in input
        .as_object()
        .ok_or_else(|| invalid("Expected object"))?
    {
        if matches!(key.as_str(), "name" | "identifier") {
            continue;
        }
        if !matches!(
            key.as_str(),
            "description"
                | "queryLanguage"
                | "queryString"
                | "logGroupIdentifiers"
                | "scheduleExpression"
                | "timezone"
                | "startTimeOffset"
                | "endTimeOffset"
                | "destinationConfiguration"
                | "scheduleStartTime"
                | "scheduleEndTime"
                | "executionRoleArn"
                | "state"
                | "tags"
        ) || key == "tags" && !create
        {
            return Err(invalid(format!("Unknown scheduled query field {key}")));
        }
        document[key] = value.clone();
    }
    if document.get("description").is_some() {
        string(&document, "description", 0, 1024)?;
    }
    one_of(&document, "queryLanguage", &["CWLI", "SQL", "PPL"])?;
    if document["queryLanguage"] != "CWLI" {
        return Err(Error::unsupported(
            "SQL/PPL scheduled Logs Insights execution",
        ));
    }
    one_of(&document, "state", &["ENABLED", "DISABLED"])?;
    role(string(&document, "executionRoleArn", 1, 2048)?)?;
    string(&document, "timezone", 1, 256)?;
    if let Some(groups) = document.get("logGroupIdentifiers") {
        let groups = groups
            .as_array()
            .filter(|groups| (1..=50).contains(&groups.len()))
            .ok_or_else(|| invalid("logGroupIdentifiers requires 1 to 50 groups"))?;
        for group in groups {
            let group = group
                .as_str()
                .filter(|v| !v.is_empty() && v.len() <= 2048)
                .ok_or_else(|| invalid("Invalid log group identifier"))?;
            if group.starts_with("arn:") {
                if !group.contains(":logs:") || !group.contains(":log-group:") {
                    return Err(invalid("Invalid log group ARN"));
                }
            } else {
                valid_group(group).map_err(|e| invalid(e.message))?;
            }
        }
    }
    let start = integer(&document, "startTimeOffset")?;
    let end = integer(&document, "endTimeOffset")?;
    if start <= end || start.checked_mul(1000).is_none() {
        return Err(invalid(
            "startTimeOffset must exceed endTimeOffset without overflowing milliseconds",
        ));
    }
    for field in ["scheduleStartTime", "scheduleEndTime"] {
        if document.get(field).is_some() {
            integer(&document, field)?;
        }
    }
    if document["scheduleStartTime"]
        .as_i64()
        .zip(document["scheduleEndTime"].as_i64())
        .is_some_and(|(start, end)| start >= end)
    {
        return Err(invalid("scheduleEndTime must be after scheduleStartTime"));
    }
    valid_tags(&document["tags"]).map_err(|e| invalid(e.message))?;
    if let Some(config) = document.get("destinationConfiguration") {
        delivery::validate(ctx, config)?;
    }
    let next = runtime::next(&document, clock)?;
    document["lastUpdatedTime"] = json!(clock);
    db.execute("INSERT INTO logs_scheduled_queries(id,account,region,name,document,next_run) VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(id) DO UPDATE SET document=excluded.document,next_run=excluded.next_run",
        params![id,ctx.account,ctx.region,document["name"].as_str(),document.to_string(),next])?;
    if create {
        Ok(json!({"scheduledQueryArn":document["scheduledQueryArn"],"state":document["state"]}))
    } else {
        Ok(public(document))
    }
}
fn paging(
    ctx: &Context,
    action: &str,
    input: &Value,
    id: &str,
) -> Result<(usize, Value, Option<Value>), Error> {
    let maximum = match input.get("maxResults") {
        None => 50,
        Some(value) => value
            .as_u64()
            .filter(|v| (1..=1000).contains(v))
            .ok_or_else(|| invalid("maxResults must be between 1 and 1000"))?
            as usize,
    };
    let mut filters = input.clone();
    filters.as_object_mut().unwrap().remove("maxResults");
    filters.as_object_mut().unwrap().remove("identifier");
    let binding = scope(ctx, action, &filters, id);
    let cursor = token(input, &binding).map_err(|e| invalid(e.message))?;
    Ok((maximum, binding, cursor))
}
fn list(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    one_of(input, "state", &["ENABLED", "DISABLED"])?;
    one_of(input, "scheduleType", &["CUSTOMER_MANAGED", "AWS_MANAGED"])?;
    let (limit, binding, cursor) = paging(ctx, "ListScheduledQueries", input, "")?;
    let after = match &cursor {
        Some(value) => value["name"]
            .as_str()
            .ok_or_else(|| invalid("Invalid nextToken"))?,
        None => "",
    };
    let mut statement=db.prepare("SELECT name,document FROM logs_scheduled_queries WHERE account=?1 AND region=?2 AND name>?3 AND (?4 IS NULL OR json_extract(document,'$.state')=?4) AND (?5 IS NULL OR json_extract(document,'$.scheduleType')=?5) ORDER BY name LIMIT ?6")?;
    let rows = statement
        .query_map(
            params![
                ctx.account,
                ctx.region,
                after,
                input["state"].as_str(),
                input["scheduleType"].as_str(),
                (limit + 1) as i64
            ],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
        )?
        .collect::<Result<Vec<_>, _>>()?;
    let mut results = Vec::new();
    for (_, raw) in rows.iter().take(limit) {
        let document: Value = serde_json::from_str(raw)?;
        let mut summary = json!({});
        for key in [
            "scheduledQueryArn",
            "name",
            "state",
            "scheduleType",
            "lastTriggeredTime",
            "lastExecutionStatus",
            "scheduleExpression",
            "timezone",
            "destinationConfiguration",
            "creationTime",
            "lastUpdatedTime",
        ] {
            if let Some(value) = document.get(key) {
                summary[key] = value.clone();
            }
        }
        results.push(summary);
    }
    let mut result = json!({"scheduledQueries":results});
    if rows.len() > limit {
        result["nextToken"] = json!(encode(&binding, json!({"name":rows[limit-1].0})));
    }
    Ok(result)
}
fn history(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let (id, document) = load(db, ctx, string(input, "identifier", 1, 300)?)?;
    let start = integer(input, "startTime")?;
    let end = integer(input, "endTime")?;
    if start > end {
        return Err(invalid("endTime must not precede startTime"));
    }
    let statuses = input.get("executionStatuses").cloned().unwrap_or(json!([]));
    let values = statuses
        .as_array()
        .ok_or_else(|| invalid("executionStatuses must be an array"))?;
    for status in values {
        if !matches!(
            status.as_str(),
            Some("Running" | "InvalidQuery" | "Complete" | "Failed" | "Timeout")
        ) {
            return Err(invalid("Invalid execution status"));
        }
    }
    let (limit, binding, cursor) = paging(ctx, "GetScheduledQueryHistory", input, &id)?;
    let (before, before_id) = match &cursor {
        Some(value) => (
            value["triggered"]
                .as_i64()
                .ok_or_else(|| invalid("Invalid nextToken"))?,
            value["id"]
                .as_str()
                .ok_or_else(|| invalid("Invalid nextToken"))?,
        ),
        None => (i64::MAX, ""),
    };
    let mut statement=db.prepare("SELECT id,triggered,document FROM logs_scheduled_query_history WHERE scheduled_query_id=?1 AND triggered>=?2 AND triggered<=?3 AND (triggered<?4 OR (triggered=?4 AND id<?5)) AND (?6='[]' OR json_extract(document,'$.executionStatus') IN (SELECT value FROM json_each(?6))) ORDER BY triggered DESC,id DESC LIMIT ?7")?;
    let rows = statement
        .query_map(
            params![
                id,
                start,
                end,
                before,
                before_id,
                statuses.to_string(),
                (limit + 1) as i64
            ],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, String>(2)?,
                ))
            },
        )?
        .collect::<Result<Vec<_>, _>>()?;
    let records = rows
        .iter()
        .take(limit)
        .map(|(_, _, raw)| serde_json::from_str::<Value>(raw))
        .collect::<Result<Vec<_>, _>>()?;
    let mut result = json!({"name":document["name"],"scheduledQueryArn":document["scheduledQueryArn"],"triggerHistory":records});
    if rows.len() > limit {
        result["nextToken"] = json!(encode(
            &binding,
            json!({"id":rows[limit-1].0,"triggered":rows[limit-1].1})
        ));
    }
    Ok(result)
}
fn tags(db: &Connection, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let (id, mut document) = load(db, ctx, string(input, "resourceArn", 1, 2048)?)?;
    if action == "ListTagsForResource" {
        return Ok(json!({"tags":document["tags"]}));
    }
    if action == "TagResource" {
        valid_tags(&input["tags"]).map_err(|e| invalid(e.message))?;
        for (key, value) in input["tags"].as_object().unwrap() {
            document["tags"][key] = value.clone();
        }
        valid_tags(&document["tags"]).map_err(|e| invalid(e.message))?;
    } else {
        let keys = input["tagKeys"]
            .as_array()
            .filter(|keys| !keys.is_empty() && keys.len() <= 50)
            .ok_or_else(|| invalid("tagKeys requires 1 to 50 keys"))?;
        for key in keys {
            document["tags"]
                .as_object_mut()
                .unwrap()
                .remove(key.as_str().ok_or_else(|| invalid("Invalid tag key"))?);
        }
    }
    db.execute(
        "UPDATE logs_scheduled_queries SET document=?2 WHERE id=?1",
        params![id, document.to_string()],
    )?;
    Ok(json!({}))
}
