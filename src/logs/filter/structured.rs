use super::*;
use bigdecimal::BigDecimal;
use std::{cmp::Ordering, str::FromStr, sync::OnceLock};

pub(in crate::logs) struct JsonPattern(Condition);
enum Condition {
    And(Vec<Condition>),
    Or(Vec<Condition>),
    Check(Selector, Predicate),
    Field(Option<(Operator, Literal)>),
}
#[derive(PartialEq)]
struct Selector(Vec<Segment>);
#[derive(PartialEq)]
enum Segment {
    Name(String),
    Index(usize),
    Wildcard,
}
enum Predicate {
    Compare(Operator, Literal),
    Is(Value),
    Missing,
}
#[derive(Clone, Copy, PartialEq)]
enum Operator {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}
enum Literal {
    Text(String),
    Number(String, BigDecimal),
    Regex(regex::Regex),
}

impl JsonPattern {
    pub(super) fn parse(text: &str) -> Result<Self, Error> {
        let mut parser = Parser {
            chars: text.chars().collect(),
            at: 0,
            wildcards: 0,
            regexes: 0,
            space: false,
            field: None,
        };
        parser.expect('{')?;
        let condition = parser.expression(0)?;
        parser.expect('}')?;
        parser.spaces();
        if parser.peek().is_some() {
            return Err(invalid("Unexpected text after JSON filter"));
        }
        Ok(Self(condition))
    }
    pub(super) fn declares(&self, reference: &str) -> bool {
        let Some(selector) = reference_selector(reference) else {
            return false;
        };
        fn contains(condition: &Condition, selector: &Selector) -> bool {
            match condition {
                Condition::And(parts) | Condition::Or(parts) => {
                    parts.iter().any(|v| contains(v, selector))
                }
                Condition::Check(found, _) => found == selector,
                _ => false,
            }
        }
        contains(&self.0, &selector)
    }
    pub(super) fn value(&self, message: &str, reference: &str) -> Option<String> {
        let selector = reference_selector(reference)?;
        let root: Value = serde_json::from_str(message).ok()?;
        let (values, _) = selector.resolve(&root);
        match values.first()? {
            Value::String(value) => Some(value.clone()),
            value if value.is_number() || value.is_boolean() => Some(value.to_string()),
            _ => None,
        }
    }
    pub(super) fn matches(&self, message: &str) -> bool {
        serde_json::from_str::<Value>(message)
            .is_ok_and(|value| value.is_object() && self.0.matches(&value))
    }
}
fn reference_selector(reference: &str) -> Option<Selector> {
    let mut parser = Parser {
        chars: reference.chars().collect(),
        at: 0,
        wildcards: 0,
        regexes: 0,
        space: false,
        field: None,
    };
    let selector = parser.selector().ok()?;
    (parser.peek().is_none() && !selector.has_wildcard()).then_some(selector)
}
impl Condition {
    fn matches(&self, root: &Value) -> bool {
        match self {
            Self::And(parts) => parts.iter().all(|part| part.matches(root)),
            Self::Or(parts) => parts.iter().any(|part| part.matches(root)),
            Self::Field(_) => unreachable!("field condition in JSON pattern"),
            Self::Check(selector, predicate) => {
                let (values, wildcard_parent) = selector.resolve(root);
                match predicate {
                    Predicate::Missing => values.is_empty(),
                    Predicate::Is(expected) => values.iter().any(|value| {
                        *value == expected
                            || (expected.is_null()
                                && !selector.has_wildcard()
                                && value
                                    .as_array()
                                    .is_some_and(|array| array.iter().any(Value::is_null)))
                    }),
                    Predicate::Compare(Operator::Ne, literal) if selector.has_wildcard() => {
                        wildcard_parent
                            && !values
                                .iter()
                                .any(|value| literal.matches(Operator::Eq, value))
                    }
                    Predicate::Compare(op, literal) => {
                        values.iter().any(|value| literal.matches(*op, value))
                    }
                }
            }
        }
    }
}
impl Condition {
    fn matches_field(&self, value: &str) -> bool {
        match self {
            Self::And(parts) => parts.iter().all(|part| part.matches_field(value)),
            Self::Or(parts) => parts.iter().any(|part| part.matches_field(value)),
            Self::Field(None) => true,
            Self::Field(Some((op, literal))) => literal.matches_text(*op, value),
            Self::Check(..) => unreachable!("JSON condition in field pattern"),
        }
    }
}
impl Selector {
    fn has_wildcard(&self) -> bool {
        self.0
            .iter()
            .any(|segment| matches!(segment, Segment::Wildcard))
    }
    fn resolve<'a>(&self, root: &'a Value) -> (Vec<&'a Value>, bool) {
        let mut current = vec![root];
        let mut wildcard_parent = false;
        for segment in &self.0 {
            let mut next = Vec::new();
            if matches!(segment, Segment::Wildcard) {
                wildcard_parent = !current.is_empty();
            }
            for value in current {
                match segment {
                    Segment::Name(name) => {
                        if let Some(value) = value.as_object().and_then(|object| object.get(name)) {
                            next.push(value);
                        }
                    }
                    Segment::Index(index) => {
                        if let Some(value) = value.as_array().and_then(|array| array.get(*index)) {
                            next.push(value);
                        }
                    }
                    Segment::Wildcard => match value {
                        Value::Array(array) => next.extend(array),
                        Value::Object(object) => next.extend(object.values()),
                        _ => {}
                    },
                }
            }
            current = next;
        }
        (current, wildcard_parent)
    }
}
impl Literal {
    fn matches(&self, op: Operator, value: &Value) -> bool {
        if !value.is_string() && !value.is_number() {
            return false;
        }
        if let Self::Number(text, number) = self {
            if let Some(value) = value.as_str() {
                return match op {
                    Operator::Eq => text == value,
                    Operator::Ne => text != value,
                    _ => false,
                };
            }
            let value = value.as_number().expect("number");
            if value.as_f64().is_none() {
                return false;
            }
            let Some(actual) = BigDecimal::from_str(&number_text(value)).ok() else {
                return false;
            };
            return compare(op, actual.cmp(number));
        }
        let text = value
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| number_text(value.as_number().expect("number")));
        self.matches_text(op, &text)
    }
    fn matches_text(&self, op: Operator, text: &str) -> bool {
        let matched = match self {
            Self::Text(pattern) => wildcard(text, pattern),
            Self::Regex(regex) => regex.is_match(text),
            Self::Number(_, number) => {
                return number_value(text)
                    .map_or(op == Operator::Ne, |actual| compare(op, actual.cmp(number)));
            }
        };
        if op == Operator::Ne {
            !matched
        } else {
            matched
        }
    }
}
// Recorded AWS results preserve integer values but round floating event values
// through f64 (including underflow). Numeric filter literals keep decimal precision.
fn number_text(number: &serde_json::Number) -> String {
    let text = number.to_string();
    if !text.contains(['.', 'e', 'E']) {
        return text;
    }
    match number.as_f64().and_then(serde_json::Number::from_f64) {
        Some(number) => number.to_string(),
        None => if text.starts_with('-') {
            "-Infinity"
        } else {
            "Infinity"
        }
        .into(),
    }
}
fn compare(op: Operator, order: Ordering) -> bool {
    match op {
        Operator::Eq => order.is_eq(),
        Operator::Ne => !order.is_eq(),
        Operator::Lt => order.is_lt(),
        Operator::Le => !order.is_gt(),
        Operator::Gt => order.is_gt(),
        Operator::Ge => !order.is_lt(),
    }
}
fn wildcard(text: &str, pattern: &str) -> bool {
    let mut parts = pattern.split('*');
    let first = parts.next().expect("first part");
    let Some(mut rest) = text.strip_prefix(first) else {
        return false;
    };
    let remaining = parts.collect::<Vec<_>>();
    let Some((last, middle)) = remaining.split_last() else {
        return rest.is_empty();
    };
    for part in middle {
        let Some(at) = rest.find(part) else {
            return false;
        };
        rest = &rest[at + part.len()..];
    }
    rest.ends_with(last)
}
struct Parser {
    chars: Vec<char>,
    at: usize,
    wildcards: usize,
    regexes: usize,
    space: bool,
    field: Option<String>,
}
impl Parser {
    fn peek(&self) -> Option<char> {
        self.chars.get(self.at).copied()
    }
    fn spaces(&mut self) {
        while self.peek().is_some_and(char::is_whitespace) {
            self.at += 1;
        }
    }
    fn consume(&mut self, text: &str) -> bool {
        self.spaces();
        let count = text.chars().count();
        if self.chars[self.at..]
            .iter()
            .copied()
            .take(count)
            .eq(text.chars())
        {
            self.at += count;
            true
        } else {
            false
        }
    }
    fn expect(&mut self, token: char) -> Result<(), Error> {
        self.spaces();
        if self.peek() != Some(token) {
            return Err(invalid(format!("Expected '{token}' in filter pattern")));
        }
        self.at += 1;
        Ok(())
    }
    fn take(&mut self, predicate: impl Fn(char) -> bool) -> String {
        let start = self.at;
        while self.peek().is_some_and(&predicate) {
            self.at += 1;
        }
        self.chars[start..self.at].iter().collect()
    }
    fn quoted(&mut self, delimiter: char) -> Result<String, Error> {
        self.expect(delimiter)?;
        let mut text = String::new();
        loop {
            let c = self
                .peek()
                .ok_or_else(|| invalid("Unterminated quoted filter value"))?;
            self.at += 1;
            if c == delimiter {
                return Ok(text);
            }
            if c == '\\' && delimiter == '"' && matches!(self.peek(), Some('"' | '\\')) {
                text.push(self.peek().expect("escaped character"));
                self.at += 1;
            } else {
                text.push(c);
            }
        }
    }
    fn expression(&mut self, depth: usize) -> Result<Condition, Error> {
        let mut parts = vec![self.and(depth)?];
        while self.consume("||") {
            parts.push(self.and(depth)?);
        }
        Ok(if parts.len() == 1 {
            parts.pop().expect("part")
        } else {
            Condition::Or(parts)
        })
    }
    fn and(&mut self, depth: usize) -> Result<Condition, Error> {
        let mut parts = vec![self.atom(depth)?];
        while self.consume("&&") {
            parts.push(self.atom(depth)?);
        }
        Ok(if parts.len() == 1 {
            parts.pop().expect("part")
        } else {
            Condition::And(parts)
        })
    }
    fn atom(&mut self, depth: usize) -> Result<Condition, Error> {
        if depth > 32 {
            return Err(invalid("Filter condition nesting exceeds 32 levels"));
        }
        if self.consume("(") {
            let inner = self.expression(depth + 1)?;
            self.expect(')')?;
            return Ok(inner);
        }
        if self.space {
            return self.field_atom();
        }
        let selector = self.selector()?;
        self.spaces();
        let predicate = if self.peek().is_some_and(char::is_alphabetic) {
            let keyword = self.take(char::is_alphabetic).to_uppercase();
            self.spaces();
            let state = self.take(char::is_alphabetic).to_uppercase();
            match (keyword.as_str(), state.as_str()) {
                ("NOT", "EXISTS") => Predicate::Missing,
                ("IS", "NULL") => Predicate::Is(Value::Null),
                ("IS", "TRUE") => Predicate::Is(json!(true)),
                ("IS", "FALSE") => Predicate::Is(json!(false)),
                _ => return Err(invalid("Invalid JSON filter predicate")),
            }
        } else {
            let (op, literal) = self.comparison()?;
            Predicate::Compare(op, literal)
        };
        Ok(Condition::Check(selector, predicate))
    }
    fn comparison(&mut self) -> Result<(Operator, Literal), Error> {
        let op = [
            ("!=", Operator::Ne),
            ("<=", Operator::Le),
            (">=", Operator::Ge),
            ("=", Operator::Eq),
            ("<", Operator::Lt),
            (">", Operator::Gt),
        ]
        .into_iter()
        .find_map(|(text, op)| self.consume(text).then_some(op))
        .ok_or_else(|| invalid("Missing comparison operator"))?;
        let literal = self.literal()?;
        if !matches!(op, Operator::Eq | Operator::Ne) && !matches!(literal, Literal::Number(..)) {
            return Err(invalid("Ordering requires a numeric literal"));
        }
        Ok((op, literal))
    }
    fn field_atom(&mut self) -> Result<Condition, Error> {
        self.spaces();
        if !self.peek().is_some_and(|c| c.is_alphabetic() || c == '_') {
            return Err(invalid("Invalid field name"));
        }
        let name = self.take(|c| c.is_alphanumeric() || c == '_');
        if self.field.as_ref().is_some_and(|field| field != &name) {
            return Err(invalid("A field condition cannot refer to another field"));
        }
        self.field = Some(name);
        self.spaces();
        let predicate = if self.peek().is_some_and(|c| "=!<>".contains(c)) {
            Some(self.comparison()?)
        } else {
            None
        };
        Ok(Condition::Field(predicate))
    }
    fn selector(&mut self) -> Result<Selector, Error> {
        self.expect('$')?;
        if self.peek() != Some('.') {
            return Err(invalid("A property selector must start with $."));
        }
        let mut parts = Vec::new();
        let mut wildcard_count = 0;
        while matches!(self.peek(), Some('.' | '[')) {
            if self.peek() == Some('.') {
                self.at += 1;
                if self.peek() == Some('[') {
                    continue;
                }
                if self.peek() == Some('*') {
                    self.at += 1;
                    wildcard_count += 1;
                    parts.push(Segment::Wildcard);
                } else {
                    let name = self.take(|c| c.is_alphanumeric() || matches!(c, '_' | '-'));
                    if name.is_empty() {
                        return Err(invalid("Missing property name"));
                    }
                    parts.push(Segment::Name(name));
                }
            } else {
                self.at += 1;
                let part = match self.peek() {
                    Some('\'') => Segment::Name(self.quoted('\'')?),
                    Some('*') => {
                        self.at += 1;
                        wildcard_count += 1;
                        Segment::Wildcard
                    }
                    _ => {
                        let index = self
                            .take(|c| c.is_ascii_digit())
                            .parse::<i32>()
                            .map_err(|_| invalid("Invalid array index"))?;
                        Segment::Index(index as usize)
                    }
                };
                if self.peek() != Some(']') {
                    return Err(invalid("Expected ] in property selector"));
                }
                self.at += 1;
                parts.push(part);
            }
        }
        self.wildcards += wildcard_count;
        if parts.is_empty() || wildcard_count > 1 || self.wildcards > 3 {
            return Err(invalid(
                "Invalid property selector or wildcard quota exceeded",
            ));
        }
        Ok(Selector(parts))
    }
    fn literal(&mut self) -> Result<Literal, Error> {
        self.spaces();
        if self.peek() == Some('"') {
            return Ok(Literal::Text(self.quoted('"')?));
        }
        if self.peek() == Some('%') {
            self.at += 1;
            let body = self.take(|c| c != '%');
            self.expect('%')?;
            self.regexes += 1;
            if self.regexes > 2 {
                return Err(invalid("At most two regular expressions are allowed"));
            }
            return Ok(Literal::Regex(compile_regex(&body)?));
        }
        let delimiters = if self.space { ",]&|)" } else { "&|)}" };
        let text = self.take(|c| !c.is_whitespace() && !delimiters.contains(c));
        if number_syntax(&text) {
            let number =
                number_value(&text).ok_or_else(|| invalid("Numeric literal is out of range"))?;
            return Ok(Literal::Number(text, number));
        }
        if text.is_empty()
            || text == "null"
            || !text
                .chars()
                .all(|c| c.is_alphanumeric() || "_.*-".contains(c))
        {
            return Err(invalid("Invalid unquoted comparison value"));
        }
        Ok(Literal::Text(text))
    }
}

fn number_syntax(text: &str) -> bool {
    static NUMBER: OnceLock<regex::Regex> = OnceLock::new();
    NUMBER
        .get_or_init(|| {
            regex::Regex::new(r"^[+-]?(?:[0-9]+\.?[0-9]*|\.[0-9]+)(?:[eE][+-]?[0-9]+)?$")
                .expect("numeric grammar")
        })
        .is_match(text)
}
fn number_value(text: &str) -> Option<BigDecimal> {
    if !number_syntax(text) {
        return None;
    }
    if let Some((_, exponent)) = text.split_once(['e', 'E']) {
        exponent.parse::<i32>().ok()?;
    }
    BigDecimal::from_str(text).ok()
}

pub(in crate::logs) struct SpacePattern {
    before: Vec<Entry>,
    after: Vec<Entry>,
    ellipsis: bool,
}
struct Entry {
    name: Option<String>,
    condition: Option<Condition>,
}
impl SpacePattern {
    pub(super) fn parse(text: &str) -> Result<Self, Error> {
        let mut parser = Parser {
            chars: text.chars().collect(),
            at: 0,
            wildcards: 0,
            regexes: 0,
            space: true,
            field: None,
        };
        parser.expect('[')?;
        let mut pattern = Self {
            before: Vec::new(),
            after: Vec::new(),
            ellipsis: false,
        };
        let mut names = std::collections::BTreeSet::new();
        if parser.consume("]") {
            pattern.ellipsis = true;
        } else {
            loop {
                parser.spaces();
                if parser.consume("...") {
                    if pattern.ellipsis {
                        return Err(invalid("Only one ellipsis is allowed"));
                    }
                    pattern.ellipsis = true;
                } else {
                    parser.field = None;
                    let condition = if matches!(parser.peek(), Some(',' | ']')) {
                        None
                    } else {
                        Some(parser.expression(0)?)
                    };
                    let name = parser.field.take();
                    if let Some(name) = &name
                        && !names.insert(name.clone())
                    {
                        return Err(invalid("Duplicate field name"));
                    }
                    let entries = if pattern.ellipsis {
                        &mut pattern.after
                    } else {
                        &mut pattern.before
                    };
                    entries.push(Entry { name, condition });
                }
                if parser.consume("]") {
                    break;
                }
                parser.expect(',')?;
            }
        }
        parser.spaces();
        if parser.peek().is_some() {
            return Err(invalid("Unexpected text after space-delimited filter"));
        }
        Ok(pattern)
    }
    fn entry(&self, position: usize, count: usize) -> Option<&Entry> {
        self.before.get(position).or_else(|| {
            position
                .checked_sub(count - self.after.len())
                .and_then(|index| self.after.get(index))
        })
    }
    pub(super) fn matches<'a>(&self, message: &'a str) -> Option<Vec<&'a str>> {
        let mut fields = Vec::new();
        let mut rest = message;
        while !rest.trim_start().is_empty() {
            rest = rest.trim_start();
            let first = rest.chars().next().expect("field");
            let close = match first {
                '"' => Some('"'),
                '[' => Some(']'),
                _ => None,
            };
            let quoted_end = close.and_then(|close| rest[1..].find(close).map(|index| index + 2));
            let end =
                quoted_end.unwrap_or_else(|| rest.find(char::is_whitespace).unwrap_or(rest.len()));
            if !self.ellipsis
                && fields.len() + 1 == self.before.len()
                && !rest[end..].trim().is_empty()
            {
                fields.push(rest);
                break;
            }
            fields.push(if quoted_end.is_some() {
                &rest[1..end - 1]
            } else {
                &rest[..end]
            });
            rest = &rest[end..];
        }
        if fields.len() < self.before.len() + self.after.len()
            || (!self.ellipsis && fields.len() != self.before.len())
        {
            return None;
        }
        for (index, field) in fields.iter().enumerate() {
            if let Some(condition) = self
                .entry(index, fields.len())
                .and_then(|entry| entry.condition.as_ref())
                && !condition.matches_field(field)
            {
                return None;
            }
        }
        Some(fields)
    }
    pub(super) fn declares(&self, reference: &str) -> bool {
        let Some(name) = reference.strip_prefix('$') else {
            return false;
        };
        self.before
            .iter()
            .chain(&self.after)
            .any(|entry| entry.name.as_deref() == Some(name))
            || name
                .parse::<usize>()
                .is_ok_and(|index| index > 0 && !self.ellipsis && index <= self.before.len())
    }
    pub(super) fn value(&self, message: &str, reference: &str) -> Option<String> {
        if let Some(index) = reference
            .strip_prefix('$')
            .and_then(|v| v.parse::<usize>().ok())
            .and_then(|v| v.checked_sub(1))
        {
            return self.matches(message)?.get(index).map(|v| (*v).to_owned());
        }
        self.extracted(message)?[reference]
            .as_str()
            .map(str::to_owned)
    }
    pub(super) fn extracted(&self, message: &str) -> Option<Value> {
        let fields = self.matches(message)?;
        let values = fields
            .iter()
            .enumerate()
            .map(|(index, value)| {
                let key = self
                    .entry(index, fields.len())
                    .and_then(|entry| entry.name.as_ref())
                    .map_or_else(|| format!("${}", index + 1), |name| format!("${name}"));
                (key, json!(value))
            })
            .collect::<serde_json::Map<_, _>>();
        Some(Value::Object(values))
    }
}
