//! Local log-group discovery and field frequencies over the event time window.
use super::*;
use regex::Regex;
use std::collections::{BTreeMap, BTreeSet};

pub(super) fn tag_filters(input: &Value) -> Result<Vec<(String, Vec<(bool, Regex)>)>, Error> {
    let Some(filters) = input.get("logGroupTags") else {
        return Ok(Vec::new());
    };
    let filters = filters
        .as_array()
        .filter(|v| !v.is_empty() && v.len() <= 5)
        .ok_or_else(|| invalid("Supply 1 to 5 logGroupTags filters"))?;
    filters
        .iter()
        .map(|filter| {
            let key = required(filter, "key")?;
            if key.chars().count() > 128 {
                return Err(invalid("Invalid tag key"));
            }
            let mut patterns = Vec::new();
            if let Some(values) = filter.get("values") {
                for value in values
                    .as_array()
                    .filter(|v| v.len() <= 5)
                    .ok_or_else(|| invalid("At most 5 tag values are allowed"))?
                {
                    let value = value
                        .as_str()
                        .filter(|v| v.chars().count() <= 256)
                        .ok_or_else(|| invalid("Invalid tag value"))?;
                    let (negate, value) = value
                        .strip_prefix('!')
                        .map_or((false, value), |v| (true, v));
                    let pattern = regex::escape(value).replace("\\*", ".*");
                    patterns.push((
                        negate,
                        Regex::new(&format!(
                            "{}^{pattern}$",
                            if value.contains('*') { "(?i)" } else { "" }
                        ))
                        .map_err(|_| invalid("Invalid tag filter"))?,
                    ));
                }
            }
            Ok((key.to_owned(), patterns))
        })
        .collect()
}

pub(super) fn matches_tags(filters: &[(String, Vec<(bool, Regex)>)], tags: &Value) -> bool {
    filters.iter().all(|(key, patterns)| {
        tags[key].as_str().is_some_and(|value| {
            patterns.is_empty()
                || patterns
                    .iter()
                    .any(|(negate, pattern)| *negate != pattern.is_match(value))
        })
    })
}

pub(super) fn describe(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    prepared: Option<&encryption::Decryption>,
) -> Result<Value, Error> {
    selected_group(db, ctx, input)?;
    let (start, end) = if let Some(time) = input.get("time") {
        let center = time
            .as_i64()
            .filter(|v| *v >= 0)
            .and_then(|v| v.checked_mul(1000))
            .ok_or_else(|| invalid("time must be nonnegative epoch seconds"))?;
        (
            center.saturating_sub(480_000).max(0),
            center
                .checked_add(480_000)
                .ok_or_else(|| invalid("time is out of range"))?,
        )
    } else {
        let end = now();
        (end - 900_000, end)
    };
    let mut query = input.clone();
    query["startTime"] = json!(start);
    query["endTime"] = json!(end);
    query["limit"] = json!(10000);
    let mut counts: BTreeMap<String, u64> = BTreeMap::new();
    let mut total = 0_u64;
    loop {
        let response = events::read(db, ctx, "GetLogGroupFields", &query, prepared)?;
        for event in response["events"].as_array().expect("events") {
            total += 1;
            let mut names: BTreeSet<String> = [
                "@timestamp",
                "@ingestionTime",
                "@message",
                "@log",
                "@logStream",
            ]
            .into_iter()
            .map(str::to_owned)
            .collect();
            let parsed =
                serde_json::from_str::<Value>(event["message"].as_str().unwrap_or_default())
                    .unwrap_or(Value::Null);
            let mut pending = vec![(String::new(), &parsed)];
            while let Some((prefix, value)) = pending.pop() {
                match value {
                    Value::Object(object) => {
                        for (key, value) in object {
                            let key = if prefix.is_empty() {
                                if key.starts_with('@') {
                                    format!("@{key}")
                                } else {
                                    key.clone()
                                }
                            } else {
                                format!("{prefix}.{key}")
                            };
                            pending.push((key, value));
                        }
                    }
                    Value::Array(values) => {
                        for (index, value) in values.iter().enumerate() {
                            pending.push((format!("{prefix}.{index}"), value));
                        }
                    }
                    Value::Null => (),
                    _ if !prefix.is_empty() => {
                        names.insert(prefix);
                    }
                    _ => (),
                }
            }
            for name in names {
                *counts.entry(name).or_default() += 1;
            }
        }
        let Some(next) = response.get("nextToken") else {
            break;
        };
        query["nextToken"] = next.clone();
    }
    let mut counts = counts.into_iter().collect::<Vec<_>>();
    counts.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    Ok(
        json!({"logGroupFields":counts.into_iter().map(|(name,count)|json!({"name":name,"percent":count*100/total})).collect::<Vec<_>>()}),
    )
}

pub(super) fn name_pattern(pattern: Option<&str>) -> Result<Option<Regex>, Error> {
    pattern
        .map(|pattern| {
            let parts: Vec<_> = pattern.split('|').collect();
            if parts.len() > 5
                || parts.iter().any(|part| {
                    let part = part.strip_prefix('^').unwrap_or(part);
                    !(3..=24).contains(&part.len())
                        || !part
                            .bytes()
                            .all(|b| b.is_ascii_alphanumeric() || b".-_/#".contains(&b))
                })
            {
                return Err(invalid("Invalid logGroupNamePattern"));
            }
            Regex::new(pattern).map_err(|_| invalid("Invalid logGroupNamePattern"))
        })
        .transpose()
}
