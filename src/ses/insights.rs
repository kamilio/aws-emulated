use super::*;

fn timestamp(value: &Value) -> Result<f64, Error> {
    value
        .as_f64()
        .or_else(|| {
            value.as_str().and_then(|value| {
                value.parse().ok().or_else(|| {
                    chrono::DateTime::parse_from_rfc3339(value)
                        .ok()
                        .map(|date| date.timestamp_micros() as f64 / 1_000_000.0)
                })
            })
        })
        .filter(|value| value.is_finite())
        .ok_or_else(|| invalid("Invalid message insights timestamp"))
}

pub(super) fn validate(source: &Value) -> Result<(), Error> {
    let source = source
        .as_object()
        .ok_or_else(|| invalid("MessageInsightsDataSource must be an object"))?;
    if source.keys().any(|key| {
        !matches!(
            key.as_str(),
            "StartDate" | "EndDate" | "Include" | "Exclude" | "MaxResults"
        )
    }) {
        return Err(invalid("Unknown message insights source field"));
    }
    let start = timestamp(source.get("StartDate").unwrap_or(&Value::Null))?;
    let end = timestamp(source.get("EndDate").unwrap_or(&Value::Null))?;
    if start > end {
        return Err(invalid("StartDate must not be after EndDate"));
    }
    if source.get("MaxResults").is_some_and(|value| {
        !value
            .as_u64()
            .is_some_and(|value| (1..=10000).contains(&value))
    }) {
        return Err(invalid("MaxResults must be between 1 and 10000"));
    }
    for name in ["Include", "Exclude"] {
        let Some(filters) = source.get(name) else {
            continue;
        };
        let filters = filters
            .as_object()
            .ok_or_else(|| invalid("Invalid insights filters"))?;
        for (field, values) in filters {
            let (max_items, max_length, allowed): (usize, usize, &[&str]) = match field.as_str() {
                "FromEmailAddress" | "Destination" => (5, 320, &[]),
                "Subject" => (1, 998, &[]),
                "Isp" => (5, usize::MAX, &[]),
                "TenantName" => (5, 64, &[]),
                "LastDeliveryEvent" => (
                    5,
                    usize::MAX,
                    &[
                        "SEND",
                        "DELIVERY",
                        "TRANSIENT_BOUNCE",
                        "PERMANENT_BOUNCE",
                        "UNDETERMINED_BOUNCE",
                        "COMPLAINT",
                    ],
                ),
                "LastEngagementEvent" => (2, usize::MAX, &["OPEN", "CLICK"]),
                _ => return Err(invalid("Unknown insights filter")),
            };
            let values = values
                .as_array()
                .filter(|values| values.len() <= max_items)
                .ok_or_else(|| invalid(format!("Invalid {field} filter")))?;
            for value in values {
                let value = value
                    .as_str()
                    .filter(|value| !value.is_empty() && value.chars().count() <= max_length)
                    .ok_or_else(|| invalid(format!("Invalid {field} filter")))?;
                if matches!(
                    field.as_str(),
                    "FromEmailAddress" | "Destination" | "Subject"
                ) {
                    pattern(value)?;
                }
                if !allowed.is_empty() && !allowed.contains(&value) {
                    return Err(invalid(format!("Invalid {field} filter value")));
                }
            }
        }
    }
    Ok(())
}

fn pattern(value: &str) -> Result<(bool, String, bool), Error> {
    let mut text = String::new();
    let mut chars = value.char_indices().peekable();
    let mut suffix = false;
    let mut prefix = false;
    while let Some((index, ch)) = chars.next() {
        match ch {
            '\\' => text.push(
                chars
                    .next()
                    .map(|(_, c)| c)
                    .filter(|c| matches!(c, '*' | '\\'))
                    .ok_or_else(|| invalid("Invalid filter escape"))?,
            ),
            '*' if index == 0 => suffix = true,
            '*' if chars.peek().is_none() => prefix = true,
            '*' => return Err(invalid("Wildcards must be at the ends of a filter")),
            _ => text.push(ch),
        }
    }
    Ok((suffix, text, prefix))
}

fn matches_filters(row: &Value, filters: &Value) -> bool {
    filters.as_object().is_some_and(|filters| {
        !filters.is_empty()
            && filters.iter().all(|(field, values)| {
                let Some(value) = row[field].as_str().filter(|v| !v.is_empty()) else {
                    return false;
                };
                values.as_array().unwrap().iter().any(|item| {
                    let wanted = item.as_str().unwrap();
                    if !matches!(
                        field.as_str(),
                        "FromEmailAddress" | "Destination" | "Subject"
                    ) || !wanted.contains(['*', '\\'])
                    {
                        return value == wanted;
                    }
                    let (suffix, text, prefix) = pattern(wanted).unwrap();
                    match (suffix, prefix) {
                        (true, true) => value.contains(&text),
                        (true, false) => value.ends_with(&text),
                        (false, true) => value.starts_with(&text),
                        _ => value == text,
                    }
                })
            })
    })
}

pub(super) fn export(
    db: &Connection,
    ctx: &Context,
    source: &Value,
) -> Result<(usize, Vec<Value>), Error> {
    validate(source)?;
    let start = timestamp(&source["StartDate"])?;
    let end = timestamp(&source["EndDate"])?;
    let limit = source["MaxResults"].as_u64().unwrap_or(1000) as usize;
    let mut statement = db.prepare(
        "SELECT json_remove(document,'$.Body','$.RawData') FROM ses_messages WHERE account=?1 AND region=?2 ORDER BY rowid",
    )?;
    let documents = statement.query_map(params![ctx.account, ctx.region], |row| {
        row.get::<_, String>(0)
    })?;
    let mut processed = 0;
    let mut rows = Vec::new();
    for document in documents {
        let message: Value = serde_json::from_str(&document?)?;
        let sent = timestamp(&message["Timestamp"])?;
        if sent < start || sent > end {
            continue;
        }
        let recipients = message["AcceptedRecipients"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|address| (address, "SEND"))
            .chain(
                message["SuppressedRecipients"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .map(|entry| (&entry["EmailAddress"], "PERMANENT_BOUNCE")),
            );
        for (destination, delivery) in recipients {
            processed += 1;
            let row = json!({
                "MessageId":message["Id"],
                "Subject":message["Subject"].as_str().unwrap_or(""),
                "FromEmailAddress":message["Source"],
                "Destination":destination,
                "Timestamp":sent,
                "LastDeliveryEvent":delivery,
                "LastEngagementEvent":"",
                "Isp":"",
                "TenantName":message["TenantName"].as_str().unwrap_or("")
            });
            if (source["Include"].as_object().is_some_and(|f| !f.is_empty())
                && !matches_filters(&row, &source["Include"]))
                || matches_filters(&row, &source["Exclude"])
            {
                continue;
            }
            if rows.len() < limit {
                rows.push(row);
            }
        }
    }
    Ok((processed, rows))
}
