//! Persist syslog routing configuration; transport ingestion is separate.
use super::*;

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let endpoint = optional(input, "vpcEndpointId")?;
    if endpoint.is_some_and(|value| {
        value.strip_prefix("vpce-").is_none_or(|suffix| {
            suffix.is_empty()
                || suffix.len() > 64
                || !suffix
                    .bytes()
                    .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
        })
    }) {
        return Err(invalid("Invalid vpcEndpointId"));
    }
    let identifier = optional(input, "logGroupIdentifier")?;
    if identifier.is_some_and(|value| value.is_empty() || value.chars().count() > 2048) {
        return Err(invalid("Invalid logGroupIdentifier"));
    }
    let selected = identifier.map(|name| group(db, ctx, name)).transpose()?;
    if action == "ListSyslogConfigurations" {
        let max_results = match input.get("maxResults") {
            None => 50,
            Some(value) => match value.as_i64() {
                Some(0) => 50,
                Some(value @ 1..=50) => value,
                _ => return Err(invalid("maxResults must be an integer between 0 and 50")),
            },
        };
        let mut filters = input.clone();
        filters.as_object_mut().expect("input").remove("maxResults");
        let scope = scope(ctx, action, &filters, "");
        let cursor = token(input, &scope)?;
        let after = cursor
            .as_ref()
            .map(|v| required(v, "key"))
            .transpose()?
            .unwrap_or("");
        let mut statement = db.prepare(
            "SELECT g.name,s.document FROM logs_groups g JOIN logs_syslog_configurations s ON g.id=s.group_id
             WHERE g.account=?1 AND g.region=?2 AND g.name>?3 AND (?4 IS NULL OR g.id=?4)
               AND (?5 IS NULL OR json_extract(s.document,'$.vpcEndpointId')=?5)
             ORDER BY g.name LIMIT ?6",
        )?;
        let mut rows = statement.query(params![
            ctx.account,
            ctx.region,
            after,
            selected.as_ref().map(|(id, _)| id),
            endpoint,
            max_results + 1
        ])?;
        let mut values = Vec::<Value>::new();
        let mut key = String::new();
        let mut result = json!({});
        while let Some(row) = rows.next()? {
            if values.len() == max_results as usize {
                result["nextToken"] = json!(encode(&scope, json!({"key":key})));
                break;
            }
            key = row.get(0)?;
            values.push(serde_json::from_str(&row.get::<_, String>(1)?)?);
        }
        result["syslogConfigurations"] = Value::Array(values);
        return Ok(result);
    }
    let (id, log_group) = selected.ok_or_else(|| invalid("logGroupIdentifier is required"))?;
    match action {
        "PutSyslogConfiguration" => {
            let created: Option<i64> = db
                .query_row(
                    "SELECT json_extract(document,'$.createdAt') FROM logs_syslog_configurations WHERE group_id=?1",
                    [&id],
                    |row| row.get(0),
                )
                .optional()?;
            let mut document = json!({
                "logGroupArn": log_group["logGroupArn"],
                "sourceType": "VPCE",
                "createdAt": created.unwrap_or_else(now),
            });
            if let Some(endpoint) = endpoint {
                document["vpcEndpointId"] = json!(endpoint);
            }
            db.execute(
                "INSERT INTO logs_syslog_configurations(group_id,document) VALUES(?1,?2) ON CONFLICT(group_id) DO UPDATE SET document=excluded.document",
                params![id, document.to_string()],
            )?;
        }
        "DeleteSyslogConfiguration" => {
            db.execute(
                "DELETE FROM logs_syslog_configurations WHERE group_id=?1 AND (?2 IS NULL OR json_extract(document,'$.vpcEndpointId')=?2)",
                params![id, endpoint],
            )?;
        }
        _ => return Err(Error::unsupported(action)),
    }
    Ok(json!({}))
}
