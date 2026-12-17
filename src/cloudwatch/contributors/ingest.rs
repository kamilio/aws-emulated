//! Compile documented Contributor Insights definitions once per native Logs batch.
use crate::{Context, Error};
use rusqlite::{Connection, params};
use serde_json::Value;
use std::collections::{BTreeMap, HashSet};

fn invalid(message: impl Into<String>) -> Error {
    Error::new("InvalidParameterValue", message)
}

enum Segment {
    Field(String),
    Index(usize),
}
struct Field(Vec<Segment>);
impl Field {
    fn parse(text: &str, clf: bool, aliases: &BTreeMap<String, usize>) -> Result<Self, Error> {
        if clf {
            let index = aliases
                .get(text)
                .copied()
                .or_else(|| text.parse::<usize>().ok())
                .filter(|v| *v > 0)
                .ok_or_else(|| {
                    invalid("CLF fields require a positive index or a declared Fields alias")
                })?;
            return Ok(Self(vec![Segment::Index(index - 1)]));
        }
        let mut remaining = text
            .strip_prefix('$')
            .ok_or_else(|| invalid("JSON fields require a $.property path"))?;
        let mut parts = Vec::new();
        while !remaining.is_empty() {
            if let Some(tail) = remaining.strip_prefix('.') {
                let length = tail
                    .bytes()
                    .take_while(|v| v.is_ascii_alphanumeric())
                    .count();
                if length == 0 || !tail.as_bytes()[0].is_ascii_alphabetic() {
                    return Err(invalid("Invalid JSON property path"));
                }
                parts.push(Segment::Field(tail[..length].to_owned()));
                remaining = &tail[length..];
            } else if let Some(tail) = remaining.strip_prefix('[') {
                let (number, tail) = tail
                    .split_once(']')
                    .ok_or_else(|| invalid("Invalid JSON array index"))?;
                if number.is_empty() || !number.bytes().all(|v| v.is_ascii_digit()) {
                    return Err(invalid("Invalid JSON array index"));
                }
                parts.push(Segment::Index(
                    number
                        .parse()
                        .map_err(|_| invalid("JSON array index is too large"))?,
                ));
                remaining = tail;
            } else {
                return Err(invalid("Unsupported JSON property path"));
            }
        }
        if !matches!(parts.first(), Some(Segment::Field(_))) {
            return Err(invalid("JSON fields require a $.property path"));
        }
        Ok(Self(parts))
    }
    fn value<'a>(&self, event: &'a Value) -> Option<&'a Value> {
        self.0.iter().try_fold(event, |value, part| match part {
            Segment::Field(name) => value.as_object()?.get(name),
            Segment::Index(index) => value.as_array()?.get(*index),
        })
    }
}
enum Operator {
    In(Vec<String>),
    NotIn(Vec<String>),
    StartsWith(Vec<String>),
    Greater(f64),
    Less(f64),
    Equal(f64),
    NotEqual(f64),
    Present(bool),
}
struct Filter {
    field: Field,
    operator: Operator,
}
struct Rule {
    groups: Vec<String>,
    arns: bool,
    clf: bool,
    keys: Vec<Field>,
    value: Option<Field>,
    filters: Vec<Filter>,
}

pub(super) fn validate(definition: &Value) -> Result<(), Error> {
    Rule::parse(definition).map(|_| ())
}

impl Rule {
    fn parse(definition: &Value) -> Result<Self, Error> {
        let object = definition
            .as_object()
            .ok_or_else(|| invalid("RuleDefinition must be an object"))?;
        if object.keys().any(|key| {
            !matches!(
                key.as_str(),
                "Schema"
                    | "LogGroupNames"
                    | "LogGroupARNs"
                    | "LogFormat"
                    | "Fields"
                    | "Contribution"
                    | "AggregateOn"
            )
        }) {
            return Err(invalid("Unsupported Contributor Insights definition field"));
        }
        if definition["Schema"] != serde_json::json!({"Name":"CloudWatchLogRule","Version":1}) {
            return Err(invalid("Schema must be CloudWatchLogRule version 1"));
        }
        let arns = definition.get("LogGroupARNs").is_some();
        if arns == definition.get("LogGroupNames").is_some() {
            return Err(invalid(
                "Specify exactly one of LogGroupNames or LogGroupARNs",
            ));
        }
        let groups = definition[if arns {
            "LogGroupARNs"
        } else {
            "LogGroupNames"
        }]
        .as_array()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| invalid("Log group selectors must be a nonempty array"))?;
        let groups = groups
            .iter()
            .map(|group| {
                let group = group
                    .as_str()
                    .filter(|v| !v.is_empty())
                    .ok_or_else(|| invalid("Log group selector must be a string"))?;
                if arns {
                    let parts = group.splitn(6, ':').collect::<Vec<_>>();
                    if parts.len() != 6
                        || parts[0] != "arn"
                        || !matches!(parts[1], "aws" | "aws-cn" | "aws-us-gov")
                        || parts[2] != "logs"
                        || parts[3].is_empty()
                        || parts[3].contains('*')
                        || !(parts[4] == "*"
                            || parts[4].len() == 12 && parts[4].bytes().all(|v| v.is_ascii_digit()))
                    {
                        return Err(invalid("Invalid LogGroupARNs selector"));
                    }
                    let name = parts[5]
                        .strip_prefix("log-group:")
                        .or_else(|| parts[5].strip_prefix("log-group/"))
                        .ok_or_else(|| invalid("Invalid log group ARN resource"))?;
                    prefix(name)?;
                } else {
                    prefix(group)?;
                }
                Ok(group.to_owned())
            })
            .collect::<Result<Vec<_>, Error>>()?;
        let clf = match definition["LogFormat"].as_str() {
            Some("JSON") => false,
            Some("CLF") => true,
            _ => return Err(invalid("LogFormat must be JSON or CLF")),
        };
        let mut aliases = BTreeMap::new();
        if let Some(fields) = definition.get("Fields") {
            if !clf {
                return Err(invalid("Fields aliases require CLF format"));
            }
            for (index, name) in fields
                .as_object()
                .ok_or_else(|| invalid("Fields must be an object"))?
            {
                let index = index
                    .parse::<usize>()
                    .ok()
                    .filter(|v| *v > 0)
                    .ok_or_else(|| invalid("Fields indexes are one-based positive integers"))?;
                let name = name
                    .as_str()
                    .filter(|v| !v.is_empty())
                    .ok_or_else(|| invalid("Fields aliases must be nonempty strings"))?;
                if aliases.insert(name.to_owned(), index).is_some() {
                    return Err(invalid("Duplicate CLF field alias"));
                }
            }
        }
        let contribution = definition["Contribution"]
            .as_object()
            .ok_or_else(|| invalid("Contribution must be an object"))?;
        if contribution
            .keys()
            .any(|key| !matches!(key.as_str(), "Keys" | "ValueOf" | "Filters"))
        {
            return Err(invalid("Unsupported Contribution field"));
        }
        let parse_field = |value: &Value| {
            Field::parse(
                value
                    .as_str()
                    .ok_or_else(|| invalid("Field selector must be a string"))?,
                clf,
                &aliases,
            )
        };
        let keys = definition["Contribution"]["Keys"]
            .as_array()
            .filter(|keys| (1..=4).contains(&keys.len()))
            .ok_or_else(|| invalid("Keys requires one to four fields"))?;
        let mut unique = HashSet::new();
        for key in keys {
            if !unique.insert(key.as_str()) {
                return Err(invalid("Duplicate contributor key"));
            }
        }
        let keys = keys
            .iter()
            .map(&parse_field)
            .collect::<Result<Vec<_>, _>>()?;
        let value = match definition["AggregateOn"].as_str() {
            Some("Count") if !contribution.contains_key("ValueOf") => None,
            Some("Sum") => Some(parse_field(&definition["Contribution"]["ValueOf"])?),
            _ => {
                return Err(invalid(
                    "AggregateOn must be Count without ValueOf or Sum with ValueOf",
                ));
            }
        };
        let mut filters = Vec::new();
        if let Some(items) = contribution.get("Filters") {
            let items = items
                .as_array()
                .filter(|items| items.len() <= 4)
                .ok_or_else(|| invalid("Filters accepts up to four entries"))?;
            for item in items {
                let object = item
                    .as_object()
                    .filter(|v| v.len() == 2 && v.contains_key("Match"))
                    .ok_or_else(|| {
                        invalid("Each filter requires Match and exactly one operator")
                    })?;
                let field = parse_field(&item["Match"])?;
                let (name, value) = object
                    .iter()
                    .find(|(key, _)| key.as_str() != "Match")
                    .expect("operator");
                let strings = || {
                    value
                        .as_array()
                        .filter(|items| (1..=10).contains(&items.len()))
                        .ok_or_else(|| invalid("String filter requires one to ten values"))?
                        .iter()
                        .map(|value| {
                            value
                                .as_str()
                                .map(str::to_owned)
                                .ok_or_else(|| invalid("Filter values must be strings"))
                        })
                        .collect::<Result<Vec<_>, _>>()
                };
                let number = || {
                    value
                        .as_f64()
                        .filter(|v| v.is_finite())
                        .ok_or_else(|| invalid("Numeric filter requires a finite number"))
                };
                let operator = match name.as_str() {
                    "In" => Operator::In(strings()?),
                    "NotIn" => Operator::NotIn(strings()?),
                    "StartsWith" => Operator::StartsWith(strings()?),
                    "GreaterThan" => Operator::Greater(number()?),
                    "LessThan" => Operator::Less(number()?),
                    "EqualTo" => Operator::Equal(number()?),
                    "NotEqualTo" => Operator::NotEqual(number()?),
                    "IsPresent" => Operator::Present(
                        value
                            .as_bool()
                            .ok_or_else(|| invalid("IsPresent requires a boolean"))?,
                    ),
                    _ => return Err(invalid("Unsupported Contributor Insights filter operator")),
                };
                filters.push(Filter { field, operator });
            }
        }
        Ok(Self {
            groups,
            arns,
            clf,
            keys,
            value,
            filters,
        })
    }
    fn applies(&self, ctx: &Context, group: &str) -> bool {
        self.groups.iter().any(|selector| {
            let name = if self.arns {
                let parts = selector.splitn(6, ':').collect::<Vec<_>>();
                if parts[1] != ctx.partition()
                    || parts[3] != ctx.region
                    || parts[4] != "*" && parts[4] != ctx.account
                {
                    return false;
                }
                &parts[5][10..]
            } else {
                selector.as_str()
            };
            name.strip_suffix('*')
                .map_or(name == group, |prefix| group.starts_with(prefix))
        })
    }
    fn contribution(&self, event: &Value) -> Option<(String, f64)> {
        let number = |value: &Value| {
            if self.clf {
                value
                    .as_str()?
                    .parse::<f64>()
                    .ok()
                    .filter(|v| v.is_finite())
            } else {
                value.as_f64().filter(|v| v.is_finite())
            }
        };
        for filter in &self.filters {
            let value = filter.field.value(event);
            let matched = match &filter.operator {
                Operator::Present(expected) => {
                    value.is_some_and(|value| !value.is_array() && !value.is_object()) == *expected
                }
                Operator::In(values) => value
                    .and_then(Value::as_str)
                    .is_some_and(|v| values.iter().any(|wanted| wanted == v)),
                Operator::NotIn(values) => value
                    .and_then(Value::as_str)
                    .is_some_and(|v| !values.iter().any(|wanted| wanted == v)),
                Operator::StartsWith(values) => value
                    .and_then(Value::as_str)
                    .is_some_and(|v| values.iter().any(|wanted| v.starts_with(wanted))),
                Operator::Greater(threshold) => {
                    value.and_then(number).is_some_and(|v| v > *threshold)
                }
                Operator::Less(threshold) => value.and_then(number).is_some_and(|v| v < *threshold),
                Operator::Equal(threshold) => {
                    value.and_then(number).is_some_and(|v| v == *threshold)
                }
                Operator::NotEqual(threshold) => {
                    value.and_then(number).is_some_and(|v| v != *threshold)
                }
            };
            if !matched {
                return None;
            }
        }
        let keys = self
            .keys
            .iter()
            .map(|key| match key.value(event)? {
                Value::String(value) => Some(value.clone()),
                Value::Number(value) => Some(value.to_string()),
                Value::Bool(value) => Some(value.to_string()),
                _ => None,
            })
            .collect::<Option<Vec<_>>>()?;
        let value = match &self.value {
            Some(field) => number(field.value(event)?)?,
            None => 1.0,
        };
        Some((
            serde_json::to_string(&keys).expect("contributor keys"),
            value,
        ))
    }
}
fn prefix(value: &str) -> Result<(), Error> {
    let prefix = value.strip_suffix('*').unwrap_or(value);
    if value.is_empty() || prefix.contains('*') || prefix.chars().any(char::is_control) {
        return Err(invalid("Log group wildcards are supported only at the end"));
    }
    Ok(())
}

fn clf(message: &str) -> Option<Value> {
    let mut fields = Vec::new();
    let mut input = message.trim();
    while !input.is_empty() {
        let first = input.as_bytes()[0];
        if first == b'"' || first == b'[' {
            let end = if first == b'[' { ']' } else { '"' };
            let mut field = String::new();
            let mut escaped = false;
            let mut closing = None;
            for (offset, ch) in input[1..].char_indices() {
                if escaped {
                    field.push(ch);
                    escaped = false;
                } else if ch == '\\' {
                    escaped = true;
                } else if ch == end {
                    closing = Some(offset + 2);
                    break;
                } else {
                    field.push(ch);
                }
            }
            input = &input[closing?..];
            if !input.is_empty() && !input.starts_with(char::is_whitespace) {
                return None;
            }
            fields.push(Value::String(field));
        } else {
            let end = input.find(char::is_whitespace).unwrap_or(input.len());
            fields.push(Value::String(input[..end].to_owned()));
            input = &input[end..];
        }
        input = input.trim_start();
    }
    Some(Value::Array(fields))
}

pub(crate) fn ingest(
    db: &Connection,
    ctx: &Context,
    group: &str,
    events: &[(i64, &str)],
    transformed_metrics: &[(i64, &str)],
) -> Result<(), Error> {
    if events.is_empty() {
        return Ok(());
    }
    let mut select=db.prepare("SELECT id,document FROM cloudwatch_contributor_rules WHERE account=?1 AND region=?2 AND json_extract(document,'$.State')='ENABLED'")?;
    let saved = select
        .query_map(params![ctx.account, ctx.region], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    let mut rules = Vec::new();
    for (id, document) in saved {
        let document: Value = serde_json::from_str(&document)?;
        if document["ManagedRule"] == true {
            continue;
        }
        let definition: Value = serde_json::from_str(
            document["Definition"]
                .as_str()
                .ok_or_else(|| invalid("Stored contributor definition is not a string"))?,
        )?;
        let rule = Rule::parse(&definition)?;
        if rule.applies(ctx, group) {
            rules.push((id, rule, document["ApplyOnTransformedLogs"] == true));
        }
    }
    if rules.is_empty() {
        return Ok(());
    }
    super::expire(db)?;
    let json_needed = rules.iter().any(|(_, rule, _)| !rule.clf);
    let clf_needed = rules.iter().any(|(_, rule, _)| rule.clf);
    let mut insert=db.prepare("INSERT INTO cloudwatch_contributor_events(rule_id,timestamp,keys,value) VALUES(?1,?2,?3,?4)")?;
    for (transformed, events) in [
        (false, events),
        (
            true,
            if transformed_metrics.is_empty() {
                events
            } else {
                transformed_metrics
            },
        ),
    ] {
        if !rules.iter().any(|(_, _, mode)| *mode == transformed) {
            continue;
        }
        for (timestamp, message) in events {
            let json = if json_needed {
                serde_json::from_str::<Value>(message).ok()
            } else {
                None
            };
            let common = if clf_needed { clf(message) } else { None };
            for (id, rule, mode) in &rules {
                if *mode != transformed {
                    continue;
                }
                let event = if rule.clf {
                    common.as_ref()
                } else {
                    json.as_ref()
                };
                if let Some((keys, value)) = event.and_then(|event| rule.contribution(event)) {
                    insert.execute(params![id, *timestamp as f64 / 1000.0, keys, value])?;
                }
            }
        }
    }
    Ok(())
}
