use super::*;
mod expression;
use expression::Expression;
mod lookup;
mod stats;
use bigdecimal::BigDecimal;
use lookup::Lookup;
use regex::Regex;
use stats::{Groups, Stats};
use std::{
    cmp::Ordering,
    collections::{BTreeMap, HashMap},
    str::FromStr,
};

pub(super) struct Query {
    pub(super) unmask: bool,
    pub(super) indexes: Vec<(String, Vec<String>)>,
    fields: Vec<String>,
    stages: Vec<Stage>,
    sort: Option<(String, bool)>,
    dedup: Vec<String>,
    limit: usize,
    stats: Vec<Stats>,
}
enum Stage {
    Compute(String, Expression),
    Filter(Vec<Comparison>),
    Lookup(Lookup),
}
struct Comparison {
    field: String,
    predicate: Predicate,
}
enum Predicate {
    Ordered { direction: Ordering, inclusive: bool, number: BigDecimal },
    Equal {
        negate: bool,
        literal: String,
        number: Option<BigDecimal>,
    },
    Present,
    Like {
        negate: bool,
        literal: String,
        regex: Option<Regex>,
    },
}
impl Comparison {
    fn matches(&self, value: Option<String>) -> bool {
        match &self.predicate {
            Predicate::Present => value.is_some(),
            Predicate::Ordered { direction, inclusive, number } => value
                .and_then(|s| BigDecimal::from_str(&s).ok())
                .is_some_and(|n| n.cmp(number) == *direction || (*inclusive && n == *number)),
            Predicate::Equal {
                negate,
                literal,
                number,
            } => {
                let equal = value.is_some_and(|value| match number {
                    Some(number) => {
                        BigDecimal::from_str(&value).is_ok_and(|actual| actual == *number)
                    }
                    None => value == *literal,
                });
                *negate != equal
            }
            Predicate::Like {
                negate,
                literal,
                regex,
            } => value.is_some_and(|value| {
                *negate
                    != regex
                        .as_ref()
                        .map_or_else(|| value.contains(literal), |regex| regex.is_match(&value))
            }),
        }
    }
}

impl Query {
    pub(super) fn parse(source: &str, limit: usize) -> Result<Self, String> {
        let mut query = Self {
            unmask: false,
            indexes: Vec::new(),
            fields: Vec::new(),
            stages: Vec::new(),
            sort: None,
            dedup: Vec::new(),
            limit,
            stats: Vec::new(),
        };
        let mut stages = Vec::new();
        let mut start = 0;
        let mut position = 0;
        while position < source.len() {
            let ch = source.as_bytes()[position];
            let regex = ch == b'/' && source[start..position]
                .split_whitespace().next().is_some_and(|c| c.eq_ignore_ascii_case("filter") || c.eq_ignore_ascii_case("where"));
            if matches!(ch, b'\'' | b'"') || regex {
                let (_, tail) = delimited(&source[position..])?;
                position = source.len() - tail.len();
            } else {
                if ch == b'|' {
                    stages.push(&source[start..position]);
                    start = position + 1;
                }
                position += 1;
            }
        }
        stages.push(&source[start..]);
        let mut limited = false;
        let mut display = None;
        for stage in stages {
            let stage = stage.trim();
            let (command, arguments) = stage.split_once(char::is_whitespace).unwrap_or((stage, ""));
            let arguments = arguments.trim();
            let command = command.to_ascii_lowercase();
            if !query.stats.is_empty()
                && matches!(
                    command.as_str(),
                    "filterindex"
                        | "dedup"
                        | "lookup"
                        | "cidrlookup"
                )
            {
                return Err(format!("Unsupported command after stats: {command}"));
            }
            match command.as_str() {
                "unmask" if arguments.is_empty() => query.unmask = true,
                "display" => {
                    let names = fields(arguments)?;
                    if let Some(stats) = query.stats.last_mut() {
                        if names.iter().any(|name| !stats.output_name(name)) {
                            return Err("Unknown display field after stats".into());
                        }
                        stats.display = Some(names);
                    } else {
                        display = Some(names);
                    }
                }
                "fields" => {
                    for term in arguments.split(',').map(str::trim) {
                        let (source, name) = alias(term)?;
                        let computed = (source != name || !valid_field(source))
                            .then(|| Expression::parse(source, None)).transpose()?;
                        if let Some(stats) = query.stats.last_mut() {
                            if let Some(expression) = computed {
                                stats.compute(name, expression)?;
                            } else if !stats.output_name(name) {
                                return Err("Unknown field after stats".into());
                            }
                        } else {
                            if let Some(expression) = computed {
                                query.stages.push(Stage::Compute(name.into(), expression));
                            }
                            if !query.fields.iter().any(|v| v == name) {
                                query.fields.push(name.into());
                            }
                        }
                    }
                }
                "filter" | "where" => {
                    let comparisons = disjunction(arguments)?;
                    if let Some(stats) = query.stats.last_mut() {
                        if limited || comparisons.iter().any(|c| !stats.output_name(&c.field)) {
                            return Err("Invalid filter after stats".into());
                        }
                        stats.filters.push(comparisons);
                    } else {
                        query.stages.push(Stage::Filter(comparisons));
                    }
                }
                "filterindex" => {
                    let end = arguments
                        .find(|c: char| c.is_whitespace() || c == '=')
                        .unwrap_or(arguments.len());
                    let field = &arguments[..end];
                    let mut tail = arguments[end..].trim();
                    let comparisons = if keyword(&mut tail, "in") {
                        let mut rest = tail
                            .strip_prefix('[')
                            .and_then(|v| v.strip_suffix(']'))
                            .ok_or("filterIndex IN requires an array")?
                            .trim();
                        let mut comparisons = vec![];
                        while !rest.is_empty() {
                            let end = if rest.starts_with(['\'', '\"']) {
                                let (_, tail) = delimited(rest)?;
                                rest.len() - tail.len()
                            } else {
                                rest.find(',').unwrap_or(rest.len())
                            };
                            comparisons
                                .extend(disjunction(&format!("{field} = {}", &rest[..end]))?);
                            rest = rest[end..].trim_start();
                            if rest.is_empty() {
                                break;
                            }
                            rest = rest
                                .strip_prefix(',')
                                .ok_or("Invalid filterIndex IN separator")?
                                .trim_start();
                            if rest.is_empty() {
                                return Err("Missing filterIndex IN value".into());
                            }
                        }
                        comparisons
                    } else {
                        disjunction(arguments)?
                    };
                    let field = comparisons
                        .first()
                        .ok_or("Missing filterIndex predicate")?
                        .field
                        .clone();
                    let mut values = vec![];
                    for comparison in comparisons {
                        if comparison.field != field {
                            return Err("filterIndex requires one field".into());
                        }
                        match comparison.predicate {
                            Predicate::Equal {
                                negate: false,
                                literal,
                                number,
                            } => values.push(super::super::indexes::key(
                                &number.map_or(literal, |n| n.normalized().to_string()),
                            )),
                            _ => return Err("filterIndex supports only equality and IN".into()),
                        }
                    }
                    query.indexes.push((field, values));
                }

                "lookup" | "cidrlookup" => {
                    if query.sort.is_some() || limited || !query.dedup.is_empty() {
                        return Err("Unsupported lookup after sort, limit or dedup".into());
                    }
                    let lookup = Lookup::parse(arguments, command == "cidrlookup")?;
                    for field in lookup.output_fields() {
                        if !query.fields.contains(field) {
                            query.fields.push(field.clone());
                        }
                    }
                    query.stages.push(Stage::Lookup(lookup));
                }
                "sort" | "order" => {
                    let (field, descending) = match arguments.rsplit_once(char::is_whitespace) {
                        Some((field, direction))
                            if direction.eq_ignore_ascii_case("asc")
                                || direction.eq_ignore_ascii_case("desc") =>
                        {
                            (field.trim_end(), direction.eq_ignore_ascii_case("desc"))
                        }
                        _ => (arguments, false),
                    };
                    if !query.stats.last().map_or_else(|| valid_field(field), |stats| stats.output_name(field)) {
                        return Err("Unsupported sort expression".into());
                    }
                    query.sort = Some((field.into(), descending));
                }
                "stats" => {
                    if query.stats.len() >= 10
                        || query.sort.is_some()
                        || limited
                        || !query.dedup.is_empty()
                    {
                        return Err("Unsupported stats stage order".into());
                    }
                    let stats = Stats::parse(arguments)?;
                    if let Some(previous) = query.stats.last() {
                        stats.validate_inputs(previous)?;
                    }
                    query.stats.push(stats);
                }
                "dedup" => query.dedup = fields(arguments)?,
                "limit" => {
                    let requested = arguments.parse::<usize>().map_err(|_| "Invalid limit")?;
                    query.limit = requested.min(limit);
                    limited = true;
                }
                _ => return Err(format!("Unsupported query command: {command}")),
            }
        }
        if let Some(names) = display { query.fields = names; }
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

    pub(super) fn tables(&self) -> std::collections::BTreeSet<&str> {
        self.stages
            .iter()
            .filter_map(|stage| match stage {
                Stage::Lookup(lookup) => Some(lookup.table()),
                _ => None,
            })
            .collect()
    }
    pub(super) fn bind(&mut self, snapshots: Vec<(String, String)>) -> Result<(), String> {
        let mut bytes = 0usize;
        for (name, raw) in snapshots {
            let mut reader = csv::ReaderBuilder::new().from_reader(raw.as_bytes());
            let columns: Vec<String> = reader
                .headers()
                .map_err(|e| e.to_string())?
                .iter()
                .map(str::to_owned)
                .collect();
            let mut rows = Vec::new();
            for record in reader.records() {
                let record = record.map_err(|e| e.to_string())?;
                bytes = bytes.saturating_add(
                    record.len() * std::mem::size_of::<String>()
                        + record.as_slice().len()
                        + std::mem::size_of::<Vec<String>>(),
                );
                if bytes > 64 * 1024 * 1024 {
                    return Err("Native lookup indexes exceed 64 MiB".into());
                }
                rows.push(record.iter().map(str::to_owned).collect::<Vec<_>>());
            }
            let rows = std::sync::Arc::new(rows);
            for stage in &mut self.stages {
                if let Stage::Lookup(lookup) = stage {
                    if lookup.table() == name {
                        lookup.bind(&columns, rows.clone(), &mut bytes)?;
                    }
                }
            }
        }
        if self
            .stages
            .iter()
            .any(|stage| matches!(stage,Stage::Lookup(lookup) if !lookup.bound()))
        {
            return Err("Missing lookup snapshot".into());
        }
        Ok(())
    }

    pub(super) fn consider(&self, row: Row, results: &mut Results) {
        let mut parsed = serde_json::from_str::<Value>(&row.message).unwrap_or(Value::Null);
        for stage in &self.stages {
            match stage {
                Stage::Filter(any)
                    if !any
                        .iter()
                        .any(|filter| filter.matches(row.resolve(&parsed, &filter.field))) =>
                {
                    return;
                }
                Stage::Compute(name, expression) => {
                    let value = expression.evaluate(&[], &|field| row.resolve(&parsed, field));
                    if !parsed.is_object() {
                        parsed = json!({});
                    }
                    parsed[name] = value.map_or(Value::Null, Value::String);
                }
                Stage::Lookup(lookup) => lookup.apply(&row, &mut parsed),
                _ => {}
            }
        }
        if let Some(stats) = self.stats.first() {
            stats.consider(Some(row.timestamp), |name| row.resolve(&parsed, name), &mut results.groups);
            return;
        }
        results.matched += 1;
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
    groups: Groups,
    matched: usize,
}
impl Results {
    pub(super) fn rows(self, query: &Query) -> (Vec<Vec<Value>>, usize) {
        if let Some((stats, remaining)) = query.stats.split_first() {
            stats.finish(self.groups, remaining, query.sort.as_ref(), query.limit)
        } else {
            let matched = self.matched;
            (
                self.rows.into_values().map(|(row, _)| row).collect(),
                matched,
            )
        }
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
// CWLI places all-digit strings after mixed text. Embedded digit runs
// compare by length first, so no integer conversion or overflow is needed.
fn natural_order(a: &str, b: &str) -> Ordering {
    let numeric = |s: &str| !s.is_empty() && s.bytes().all(|c| c.is_ascii_digit());
    match (numeric(a), numeric(b)) {
        (true, true) => {
            let x = a.trim_start_matches('0');
            let y = b.trim_start_matches('0');
            return x.len().cmp(&y.len()).then_with(|| x.cmp(y)).then_with(|| a.cmp(b));
        }
        (true, false) => return Ordering::Greater,
        (false, true) => return Ordering::Less,
        _ => {}
    }
    let (mut x, mut y) = (a.as_bytes(), b.as_bytes());
    while let (Some(left), Some(right)) = (x.first(), y.first()) {
        if left.is_ascii_digit() && right.is_ascii_digit() {
            let m = x.iter().take_while(|c| c.is_ascii_digit()).count();
            let n = y.iter().take_while(|c| c.is_ascii_digit()).count();
            let order = m.cmp(&n).then_with(|| x[..m].cmp(&y[..n]));
            if !order.is_eq() {
                return order;
            }
            x = &x[m..];
            y = &y[n..];
        } else if left != right {
            return left.cmp(right);
        } else {
            x = &x[1..];
            y = &y[1..];
        }
    }
    x.len().cmp(&y.len())
}

impl Ord for Key {
    fn cmp(&self, other: &Self) -> Ordering {
        let order = match (&self.primary, &other.primary) {
            (SortValue::Text(a), SortValue::Text(b)) => natural_order(a, b),
            (a, b) => a.cmp(b),
        }.then(self.sequence.cmp(&other.sequence));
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
fn alias(term: &str) -> Result<(&str, &str), String> {
    static AS: std::sync::LazyLock<Regex> = std::sync::LazyLock::new(|| Regex::new(r"(?i)\s+as\s+").unwrap());
    let Some(alias) = AS.find(term) else { return Ok((term, term)); };
    let name = &term[alias.end()..];
    if !valid_field(name) || name.contains('.') {
        return Err("Invalid field alias".into());
    }
    Ok((&term[..alias.start()], name))
}

fn fields(arguments: &str) -> Result<Vec<String>, String> {
    let fields: Vec<_> = arguments.split(',').map(str::trim).collect();
    if fields.iter().any(|v| !valid_field(v)) {
        return Err("Unsupported field expression".into());
    }
    Ok(fields.into_iter().map(str::to_owned).collect())
}

// String literals retain the existing no-escape grammar; regex slashes honor backslash parity.
fn delimited(source: &str) -> Result<(&str, &str), String> {
    let delimiter = source.as_bytes()[0];
    let mut escaped = false;
    for (index, byte) in source.bytes().enumerate().skip(1) {
        if byte == delimiter && (delimiter != b'/' || !escaped) {
            return Ok((&source[1..index], &source[index + 1..]));
        }
        escaped = byte == b'\\' && !escaped;
    }
    Err("Unclosed filter literal".into())
}
fn keyword(rest: &mut &str, word: &str) -> bool {
    if rest
        .get(..word.len())
        .is_some_and(|v| v.eq_ignore_ascii_case(word))
        && rest[word.len()..].starts_with(char::is_whitespace)
    {
        *rest = rest[word.len()..].trim_start();
        true
    } else {
        false
    }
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
            if field.eq_ignore_ascii_case("ispresent") && rest.starts_with('(') {
                let end = rest.find(')').ok_or("Unclosed ispresent expression")?;
                let argument = rest[1..end].trim();
                if !valid_field(argument) {
                    return Err("Unsupported ispresent field".into());
                }
                comparisons.push(Comparison {
                    field: argument.into(),
                    predicate: Predicate::Present,
                });
                rest = &rest[end + 1..];
                expecting_term = false;
                continue;
            }
            let mut like = rest;
            let not = keyword(&mut like, "not");
            if keyword(&mut like, "like") {
                let delimiter = like.chars().next().ok_or("Missing LIKE pattern")?;
                if !matches!(delimiter, '/' | '\'' | '"') {
                    return Err("Unsupported LIKE pattern".into());
                }
                let (literal, tail) = delimited(like)?;
                let regex = if delimiter == '/' {
                    Some(Regex::new(literal).map_err(|_| "Invalid regular expression")?)
                } else {
                    if literal.contains('\\') {
                        return Err("Escaped filter literals are unsupported".into());
                    }
                    None
                };
                comparisons.push(Comparison {
                    field: field.into(),
                    predicate: Predicate::Like {
                        negate: not,
                        literal: literal.into(),
                        regex,
                    },
                });
                rest = tail;
                expecting_term = false;
                continue;
            }
            let negate = rest.starts_with("!=");
            let direction = match rest.as_bytes().first() {
                Some(b'<') => Some(Ordering::Less),
                Some(b'>') => Some(Ordering::Greater),
                _ => None,
            };
            let operator = if direction.is_some() {
                if rest.as_bytes().get(1) == Some(&b'=') { 2 } else { 1 }
            } else if negate || rest.starts_with("==") {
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
                predicate: if let Some(direction) = direction {
                    Predicate::Ordered {
                        direction,
                        inclusive: operator == 2,
                        number: number.ok_or("Expected numeric comparison")?,
                    }
                } else {
                    Predicate::Equal { negate, literal, number }
                },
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
    pub entity: serde_json::Map<String, Value>,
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
            _ if field.starts_with("@entity.") => self.entity.get(field)?.as_str().map(str::to_owned),
            _ => {
                if !valid_field(field) {
                    return parsed.get(field)?.as_str().map(str::to_owned);
                }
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
        record.as_object_mut().unwrap().extend(self.entity.clone());
        // GetLogRecord uses epoch milliseconds; query result tables use formatted UTC instants.
        record["@timestamp"] = json!(self.timestamp.to_string());
        record["@ingestionTime"] = json!(self.ingested.to_string());
        record
    }
}

#[cfg(test)]
mod tests;
