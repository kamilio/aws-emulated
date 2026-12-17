//! Durable workspace settings and query logging control-plane configuration.
use super::*;

pub(super) fn migrate(db: &Connection) -> Result<(), Error> {
    db.execute_batch("CREATE TABLE IF NOT EXISTS aps_configuration(account TEXT NOT NULL,region TEXT NOT NULL,workspace TEXT NOT NULL,document TEXT NOT NULL,PRIMARY KEY(account,region,workspace),FOREIGN KEY(account,region,workspace) REFERENCES aps_workspaces(account,region,id) ON DELETE CASCADE);
        CREATE TABLE IF NOT EXISTS aps_query_logging(account TEXT NOT NULL,region TEXT NOT NULL,workspace TEXT NOT NULL,document TEXT NOT NULL,PRIMARY KEY(account,region,workspace),FOREIGN KEY(account,region,workspace) REFERENCES aps_workspaces(account,region,id) ON DELETE CASCADE);")?;
    Ok(())
}

fn integer(value: &Value, minimum: i64, maximum: i64, name: &str) -> Result<(), Error> {
    if !value.as_i64().is_some_and(|v| v >= minimum && v <= maximum) {
        return Err(invalid(format!(
            "{name} must be an integer between {minimum} and {maximum}"
        )));
    }
    Ok(())
}

fn label_name(value: &str, metric: bool) -> bool {
    let mut chars = value.bytes();
    chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == b'_' || (metric && c == b':'))
        && chars.all(|c| c.is_ascii_alphanumeric() || c == b'_' || (metric && c == b':'))
}

fn validate_settings(input: &Value) -> Result<(), Error> {
    if input.get("limitsPerLabelSet").is_none() && input.get("retentionPeriodInDays").is_none() {
        return Err(invalid(
            "Specify limitsPerLabelSet or retentionPeriodInDays",
        ));
    }
    for (key, minimum) in [
        ("retentionPeriodInDays", 1),
        ("outOfOrderTimeWindowInSeconds", 0),
        ("ruleQueryOffsetInSeconds", 0),
    ] {
        if let Some(value) = input.get(key) {
            integer(value, minimum, i32::MAX.into(), key)?;
        }
    }
    if let Some(sets) = input.get("limitsPerLabelSet") {
        let sets = sets
            .as_array()
            .ok_or_else(|| invalid("limitsPerLabelSet must be an array"))?;
        for (index, entry) in sets.iter().enumerate() {
            let limits = entry
                .get("limits")
                .and_then(Value::as_object)
                .ok_or_else(|| invalid("limits must be an object"))?;
            if let Some(value) = limits.get("maxSeries") {
                integer(value, 0, i64::MAX, "maxSeries")?;
            }
            let labels = entry
                .get("labelSet")
                .and_then(Value::as_object)
                .ok_or_else(|| invalid("labelSet must be an object"))?;
            for (name, value) in labels {
                let value = value
                    .as_str()
                    .ok_or_else(|| invalid("Label values must be strings"))?;
                if !label_name(name, false)
                    || value.trim().is_empty()
                    || !value.bytes().all(|c| c.is_ascii() && !c.is_ascii_control())
                    || (name == "__name__" && !label_name(value, true))
                {
                    return Err(invalid("Invalid label name or value"));
                }
            }
            if sets[..index]
                .iter()
                .any(|other| other["labelSet"] == entry["labelSet"])
            {
                return Err(invalid("Label sets must be unique"));
            }
        }
    }
    Ok(())
}

fn destinations(input: &Value, ctx: &Context) -> Result<Value, Error> {
    let items = input
        .get("destinations")
        .and_then(Value::as_array)
        .filter(|v| v.len() == 1)
        .ok_or_else(|| invalid("destinations must contain exactly one destination"))?;
    let destination = &items[0];
    let log = required(&destination["cloudWatchLogs"], "logGroupArn")?;
    let prefix = format!(
        "arn:{}:logs:{}:{}:log-group:",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    let name = log
        .strip_prefix(&prefix)
        .and_then(|v| v.strip_suffix(":*"))
        .ok_or_else(|| {
            invalid(
                "logGroupArn must identify a log group in this account and region and end with :*",
            )
        })?;
    if name.is_empty()
        || name.len() > 512
        || !name
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b".-_#/".contains(&c))
    {
        return Err(invalid("Invalid log group name"));
    }
    integer(
        &destination["filters"]["qspThreshold"],
        0,
        i64::MAX,
        "qspThreshold",
    )?;
    Ok(json!(items))
}

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let id = required(input, "workspaceId")?;
    workspace(db, ctx, id)?;
    let settings = action.ends_with("WorkspaceConfiguration");
    let table = if settings {
        "aps_configuration"
    } else {
        "aps_query_logging"
    };
    let existing: Option<String> = db
        .query_row(
            &format!(
                "SELECT document FROM {table} WHERE account=?1 AND region=?2 AND workspace=?3"
            ),
            params![ctx.account, ctx.region, id],
            |r| r.get(0),
        )
        .optional()?;
    let existing = existing
        .map(|raw| serde_json::from_str::<Value>(&raw))
        .transpose()?;
    if settings {
        let mut doc = existing.unwrap_or_else(|| json!({"status":{"statusCode":"ACTIVE"},"retentionPeriodInDays":150,"limitsPerLabelSet":[],"outOfOrderTimeWindowInSeconds":0,"ruleQueryOffsetInSeconds":0}));
        if action == "DescribeWorkspaceConfiguration" {
            return Ok(json!({"workspaceConfiguration":doc}));
        }
        validate_settings(input)?;
        for key in [
            "retentionPeriodInDays",
            "limitsPerLabelSet",
            "outOfOrderTimeWindowInSeconds",
            "ruleQueryOffsetInSeconds",
        ] {
            if let Some(value) = input.get(key) {
                doc[key] = value.clone();
            }
        }
        db.execute("INSERT INTO aps_configuration(account,region,workspace,document) VALUES(?1,?2,?3,?4) ON CONFLICT(account,region,workspace) DO UPDATE SET document=excluded.document", params![ctx.account,ctx.region,id,doc.to_string()])?;
        return Ok(json!({"status":doc["status"]}));
    }
    match action {
        "DescribeQueryLoggingConfiguration" => {
            Ok(json!({"queryLoggingConfiguration":existing.ok_or_else(missing)?}))
        }
        "DeleteQueryLoggingConfiguration" => {
            existing.ok_or_else(missing)?;
            db.execute(
                "DELETE FROM aps_query_logging WHERE account=?1 AND region=?2 AND workspace=?3",
                params![ctx.account, ctx.region, id],
            )?;
            Ok(json!({}))
        }
        _ => {
            if action == "CreateQueryLoggingConfiguration" && existing.is_some() {
                return Err(conflict("Query logging configuration already exists"));
            }
            if action == "UpdateQueryLoggingConfiguration" && existing.is_none() {
                return Err(missing());
            }
            let destinations = destinations(input, ctx)?;
            let time = now();
            let created = existing
                .map(|v| v["createdAt"].clone())
                .unwrap_or_else(|| json!(time));
            let doc = json!({"workspace":id,"destinations":destinations,"createdAt":created,"modifiedAt":time,"status":{"statusCode":"ACTIVE"}});
            db.execute("INSERT INTO aps_query_logging(account,region,workspace,document) VALUES(?1,?2,?3,?4) ON CONFLICT(account,region,workspace) DO UPDATE SET document=excluded.document", params![ctx.account,ctx.region,id,doc.to_string()])?;
            Ok(json!({"status":doc["status"]}))
        }
    }
}
