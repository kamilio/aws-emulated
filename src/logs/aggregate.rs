//! Aggregate current group categorization without scanning log payloads.
use super::*;
use regex::Regex;
use std::collections::BTreeMap;

pub(super) fn patterns(input: &Value) -> Result<(Vec<Regex>, Vec<Regex>), Error> {
    let Some(filters) = input.get("dataSources") else {
        return Ok((vec![], vec![]));
    };
    let filters = filters
        .as_array()
        .filter(|v| !v.is_empty() && v.len() <= 5)
        .ok_or_else(|| invalid("Supply 1 to 5 dataSources"))?;
    let pattern = |value: &str| -> Result<Regex, Error> {
        if value.is_empty() || value.len() > 1024 {
            return Err(invalid("Invalid data-source pattern"));
        }
        Regex::new(&format!("^{}$", regex::escape(value).replace("\\*", ".*")))
            .map_err(|_| invalid("Invalid data-source pattern"))
    };
    let mut names = vec![];
    let mut types = vec![];
    for filter in filters {
        names.push(pattern(required(filter, "name")?)?);
        if let Some(kind) = optional(filter, "type")? {
            types.push(pattern(kind)?);
        }
    }
    Ok((names, types))
}
pub(super) fn matches(filters: &(Vec<Regex>, Vec<Regex>), tags: &Value) -> bool {
    let name = tags["cw:datasource:name"].as_str().unwrap_or("Unknown");
    let kind = tags["cw:datasource:type"].as_str().unwrap_or("Unknown");
    (filters.0.is_empty() || filters.0.iter().any(|p| p.is_match(name)))
        && (filters.1.is_empty() || filters.1.iter().any(|p| p.is_match(kind)))
}
pub(super) fn list(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let with_format = match required(input, "groupBy")? {
        "DATA_SOURCE_NAME_AND_TYPE" => false,
        "DATA_SOURCE_NAME_TYPE_AND_FORMAT" => true,
        _ => return Err(invalid("Invalid groupBy")),
    };
    let linked = boolean(input, "includeLinkedAccounts", false)?;
    if linked || input.get("accountIdentifiers").is_some() {
        return Err(Error::unsupported("Linked-account log group aggregation"));
    }
    let class = if input["logGroupClass"] == "ESSENTIALS" {
        Some("ESSENTIALS")
    } else {
        log_group_class(input)?
    };
    let pattern = fields::name_pattern(optional(input, "logGroupNamePattern")?)?;
    let filters = patterns(input)?;
    let mut statement=db.prepare("SELECT g.name,g.tags,coalesce(json_extract(g.document,'$.logGroupClass'),'STANDARD'),EXISTS(SELECT 1 FROM logs_transformers t WHERE t.group_id=g.id) FROM logs_groups g WHERE g.account=?1 AND g.region=?2 ORDER BY g.name")?;
    let mut counts: BTreeMap<(String, String, String), u64> = BTreeMap::new();
    for row in statement.query_map(params![ctx.account, ctx.region], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, String>(1)?,
            r.get::<_, String>(2)?,
            r.get::<_, bool>(3)?,
        ))
    })? {
        let (group, tags, group_class, transformed) = row?;
        if class.is_some_and(|c| c != group_class)
            || pattern.as_ref().is_some_and(|p| !p.is_match(&group))
        {
            continue;
        }
        let tags: Value = serde_json::from_str(&tags)?;
        let name = tags["cw:datasource:name"].as_str().unwrap_or("Unknown");
        let kind = tags["cw:datasource:type"].as_str().unwrap_or("Unknown");
        if !matches(&filters, &tags) {
            continue;
        }
        let format = if with_format {
            if transformed || name != "Unknown" || kind != "Unknown" {
                "Custom"
            } else {
                "Default"
            }
        } else {
            ""
        };
        *counts
            .entry((name.to_owned(), kind.to_owned(), format.to_owned()))
            .or_default() += 1;
    }
    let values = counts
        .into_iter()
        .map(|((name, kind, format), count)| {
            let key = json!([name, kind, format]).to_string();
            let mut identifiers = vec![
                json!({"key":"dataSource.Name","value":name}),
                json!({"key":"dataSource.Type","value":kind}),
            ];
            if with_format {
                identifiers.push(json!({"key":"dataSource.Format","value":format}));
            }
            (
                key,
                json!({"logGroupCount":count,"groupingIdentifiers":identifiers}),
            )
        })
        .collect();
    page(
        ctx,
        "ListAggregateLogGroupSummaries",
        input,
        "",
        values,
        "aggregateLogGroupSummaries",
        false,
    )
}
