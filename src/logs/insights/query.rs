use super::*;
use bigdecimal::BigDecimal;
use std::{
    cmp::Ordering,
    collections::{BTreeMap, HashMap},
    str::FromStr,
};

pub(super) struct Query {
    fields: Vec<String>,
    filters: Vec<Vec<Comparison>>,
    sort: Option<(String, bool)>,
    dedup: Vec<String>,
    limit: usize,
}
struct Comparison {
    field: String,
    negate: bool,
    literal: String,
    number: Option<BigDecimal>,
}

impl Query {
    pub(super) fn parse(source: &str, limit: usize) -> Result<Self, String> {
        let mut query = Self {
            fields: Vec::new(),
            filters: Vec::new(),
            sort: None,
            dedup: Vec::new(),
            limit,
        };
        let mut quote = None;
        let mut start = 0;
        let mut stages = Vec::new();
        for (index, ch) in source.char_indices() {
            if quote == Some(ch) {
                quote = None;
            } else if quote.is_none() {
                if matches!(ch, '\'' | '"') {
                    quote = Some(ch);
                } else if ch == '|' {
                    stages.push(&source[start..index]);
                    start = index + 1;
                }
            }
        }
        if quote.is_some() {
            return Err("Unclosed quoted value".into());
        }
        stages.push(&source[start..]);
        for stage in stages {
            let stage = stage.trim();
            let (command, arguments) = stage.split_once(char::is_whitespace).unwrap_or((stage, ""));
            let arguments = arguments.trim();
            match command.to_ascii_lowercase().as_str() {
                "fields" | "display" => {
                    for field in fields(arguments)? {
                        if !query.fields.contains(&field) {
                            query.fields.push(field);
                        }
                    }
                }
                "filter" | "where" => query.filters.push(disjunction(arguments)?),
                "sort" | "order" => {
                    let parts: Vec<_> = arguments.split_whitespace().collect();
                    if parts.is_empty()
                        || parts.len() > 2
                        || !valid_field(parts[0])
                        || parts.get(1).is_some_and(|v| {
                            !v.eq_ignore_ascii_case("asc") && !v.eq_ignore_ascii_case("desc")
                        })
                    {
                        return Err("Unsupported sort expression".into());
                    }
                    query.sort = Some((
                        parts[0].into(),
                        parts.get(1).is_some_and(|v| v.eq_ignore_ascii_case("desc")),
                    ));
                }
                "dedup" => query.dedup = fields(arguments)?,
                "limit" => {
                    let requested = arguments.parse::<usize>().map_err(|_| "Invalid limit")?;
                    query.limit = requested.min(limit);
                }
                _ => return Err(format!("Unsupported query command: {command}")),
            }
        }
        if query.fields.is_empty() {
            query.fields = vec!["@timestamp".into(), "@message".into()];
        }
        if !query.fields.iter().any(|v| v == "@ptr") {
            query.fields.push("@ptr".into());
        }
        if query.sort.is_none() && !query.dedup.is_empty() {
            query.sort = Some(("@timestamp".into(), true));
        }
        Ok(query)
    }

    pub(super) fn consider(&self, row: Row, results: &mut Results) {
        let parsed = serde_json::from_str::<Value>(&row.message).unwrap_or(Value::Null);
        if !self.filters.iter().all(|any| {
            any.iter().any(|filter| {
                let value = row.resolve(&parsed, &filter.field);
                let equal = value.is_some_and(|value| match &filter.number {
                    Some(number) => {
                        BigDecimal::from_str(&value).is_ok_and(|actual| actual == *number)
                    }
                    None => value == filter.literal,
                });
                filter.negate != equal
            })
        }) {
            return;
        }
        if self.limit == 0 {
            return;
        }
        let (field, descending) = self
            .sort
            .as_ref()
            .map(|(field, desc)| (field.as_str(), *desc))
            .unwrap_or(("", false));
        let primary = match field {
            "" => SortValue::Time(row.id),
            "@timestamp" => SortValue::Time(row.timestamp),
            "@ingestionTime" => SortValue::Time(row.ingested),
            _ => SortValue::Text(row.resolve(&parsed, field).unwrap_or_default()),
        };
        // Text sorts retain ingestion order for equal values; timestamp sorts reverse ties too.
        let sequence = if descending && matches!(&primary, SortValue::Text(_)) {
            -row.id
        } else {
            row.id
        };
        let key = Key {
            primary,
            sequence,
            descending,
        };
        let tuple: Vec<String> = self
            .dedup
            .iter()
            .map(|field| row.resolve(&parsed, field).unwrap_or_default())
            .collect();
        if !tuple.is_empty() {
            if let Some(previous) = results.dedup.get(&tuple) {
                if previous <= &key {
                    return;
                }
                results.rows.remove(previous);
            }
        }
        if results.rows.len() == self.limit
            && results
                .rows
                .last_key_value()
                .is_some_and(|(last, _)| &key >= last)
        {
            return;
        }
        let projected = self.fields.iter().map(|field| json!({"field":field,"value":row.resolve(&parsed,field).unwrap_or_default()})).collect();
        if !tuple.is_empty() {
            results.dedup.insert(tuple.clone(), key.clone());
        }
        results.rows.insert(key, (projected, tuple));
        if results.rows.len() > self.limit {
            let (_, (_, removed)) = results.rows.pop_last().expect("nonempty rows");
            results.dedup.remove(&removed);
        }
    }
}

#[derive(Default)]
pub(super) struct Results {
    // Retain only the best `limit` rows, even when scanning millions of matching events.
    rows: BTreeMap<Key, (Vec<Value>, Vec<String>)>,
    dedup: HashMap<Vec<String>, Key>,
}
impl Results {
    pub(super) fn rows(self) -> Vec<Vec<Value>> {
        self.rows.into_values().map(|(row, _)| row).collect()
    }
}
#[derive(Clone, Eq, PartialEq, Ord, PartialOrd)]
enum SortValue {
    Time(i64),
    Text(String),
}
#[derive(Clone, Eq, PartialEq)]
struct Key {
    primary: SortValue,
    sequence: i64,
    descending: bool,
}
impl Ord for Key {
    fn cmp(&self, other: &Self) -> Ordering {
        let order = self
            .primary
            .cmp(&other.primary)
            .then(self.sequence.cmp(&other.sequence));
        if self.descending {
            order.reverse()
        } else {
            order
        }
    }
}
impl PartialOrd for Key {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

fn valid_field(field: &str) -> bool {
    let mut parts = field.split('.');
    let first = parts.next().unwrap_or_default();
    let mut bytes = first.bytes();
    bytes
        .next()
        .is_some_and(|v| v.is_ascii_alphabetic() || v == b'_' || v == b'@')
        && bytes.all(|v| v.is_ascii_alphanumeric() || v == b'_')
        && parts.all(|v| !v.is_empty() && v.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_'))
}
fn fields(arguments: &str) -> Result<Vec<String>, String> {
    let fields: Vec<_> = arguments.split(',').map(str::trim).collect();
    if fields.iter().any(|v| !valid_field(v)) {
        return Err("Unsupported field expression".into());
    }
    Ok(fields.into_iter().map(str::to_owned).collect())
}

// An iterative grammar avoids stack growth for deeply parenthesized OR expressions.
fn disjunction(source: &str) -> Result<Vec<Comparison>, String> {
    let mut rest = source.trim();
    let mut depth = 0usize;
    let mut expecting_term = true;
    let mut comparisons = Vec::new();
    loop {
        rest = rest.trim_start();
        if expecting_term {
            if let Some(tail) = rest.strip_prefix('(') {
                depth += 1;
                rest = tail;
                continue;
            }
            let end = rest
                .find(|c: char| !(c.is_ascii_alphanumeric() || "@_.".contains(c)))
                .unwrap_or(rest.len());
            let field = &rest[..end];
            if !valid_field(field) {
                return Err("Unsupported filter field".into());
            }
            rest = rest[end..].trim_start();
            let negate = rest.starts_with("!=");
            let operator = if negate || rest.starts_with("==") {
                2
            } else if rest.starts_with('=') {
                1
            } else {
                return Err("Unsupported filter operator".into());
            };
            rest = rest[operator..].trim_start();
            let (literal, number) = if let Some(quote @ ('\'' | '"')) = rest.chars().next() {
                let tail = &rest[1..];
                let end = tail.find(quote).ok_or("Unclosed filter literal")?;
                let value = &tail[..end];
                if value.contains('\\') {
                    return Err("Escaped filter literals are unsupported".into());
                }
                rest = &tail[end + 1..];
                (value.to_string(), None)
            } else {
                let end = rest
                    .find(|c: char| !(c.is_ascii_digit() || c == '-' || c == '.'))
                    .unwrap_or(rest.len());
                let value = &rest[..end];
                let unsigned = value.strip_prefix('-').unwrap_or(value);
                let mut parts = unsigned.split('.');
                let whole = parts.next().unwrap_or_default();
                let fraction = parts.next();
                if whole.is_empty()
                    || !whole.bytes().all(|b| b.is_ascii_digit())
                    || fraction
                        .is_some_and(|v| v.is_empty() || !v.bytes().all(|b| b.is_ascii_digit()))
                    || parts.next().is_some()
                {
                    return Err("Unsupported filter literal".into());
                }
                let number = BigDecimal::from_str(value).map_err(|_| "Invalid numeric literal")?;
                rest = &rest[end..];
                if rest
                    .chars()
                    .next()
                    .is_some_and(|v| !v.is_whitespace() && v != ')')
                {
                    return Err("Unsupported numeric expression".into());
                }
                (value.to_string(), Some(number))
            };
            comparisons.push(Comparison {
                field: field.into(),
                negate,
                literal,
                number,
            });
            expecting_term = false;
        } else if let Some(tail) = rest.strip_prefix(')') {
            if depth == 0 {
                return Err("Unmatched closing parenthesis".into());
            }
            depth -= 1;
            rest = tail;
        } else if rest.is_empty() {
            if depth != 0 {
                return Err("Unclosed parenthesis".into());
            }
            return Ok(comparisons);
        } else if rest.get(..2).is_some_and(|v| v.eq_ignore_ascii_case("or"))
            && rest[2..]
                .chars()
                .next()
                .is_none_or(|v| v.is_whitespace() || v == '(')
        {
            rest = &rest[2..];
            expecting_term = true;
        } else {
            return Err("Unsupported filter expression".into());
        }
    }
}

pub(in crate::logs) struct Row {
    pub id: i64,
    pub stream_id: String,
    pub timestamp: i64,
    pub ingested: i64,
    pub message: String,
    pub group: String,
    pub stream: String,
    pub account: String,
}
impl Row {
    pub(super) fn pointer(&self) -> String {
        URL_SAFE_NO_PAD.encode(json!([self.stream_id, self.id]).to_string())
    }
    fn resolve(&self, parsed: &Value, field: &str) -> Option<String> {
        match field {
            "@ptr" => Some(self.pointer()),
            "@message" => Some(self.message.clone()),
            "@timestamp" | "@ingestionTime" => {
                chrono::DateTime::from_timestamp_millis(if field == "@timestamp" {
                    self.timestamp
                } else {
                    self.ingested
                })
                .map(|v| v.format("%Y-%m-%d %H:%M:%S%.3f").to_string())
            }
            "@log" => Some(format!("{}:{}", self.account, self.group)),
            "@logStream" => Some(self.stream.clone()),
            _ => {
                let mut value = parsed;
                for part in field.split('.') {
                    value = value.get(part)?;
                }
                match value {
                    Value::Null => None,
                    Value::String(v) => Some(v.clone()),
                    _ => Some(value.to_string()),
                }
            }
        }
    }
    pub(super) fn record(&self) -> Value {
        let parsed = serde_json::from_str::<Value>(&self.message).unwrap_or(Value::Null);
        let mut record = json!({});
        let mut pending = vec![(String::new(), &parsed)];
        while let Some((prefix, value)) = pending.pop() {
            if let Some(object) = value.as_object() {
                for (key, value) in object {
                    pending.push((
                        if prefix.is_empty() {
                            key.clone()
                        } else {
                            format!("{prefix}.{key}")
                        },
                        value,
                    ));
                }
            } else if !prefix.is_empty() && !value.is_null() {
                record[&prefix] = json!(
                    value
                        .as_str()
                        .map(str::to_owned)
                        .unwrap_or_else(|| value.to_string())
                );
            }
        }
        for field in [
            "@ptr",
            "@timestamp",
            "@ingestionTime",
            "@message",
            "@log",
            "@logStream",
        ] {
            record[field] = json!(self.resolve(&parsed, field).unwrap_or_default());
        }
        // GetLogRecord uses epoch milliseconds; query result tables use formatted UTC instants.
        record["@timestamp"] = json!(self.timestamp.to_string());
        record["@ingestionTime"] = json!(self.ingested.to_string());
        record
    }
}
