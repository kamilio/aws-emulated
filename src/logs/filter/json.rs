use super::*;
use bigdecimal::BigDecimal;
use std::{cmp::Ordering, str::FromStr, sync::OnceLock};

pub(in crate::logs) struct JsonPattern(Condition);
enum Condition {
    And(Vec<Condition>),
    Or(Vec<Condition>),
    Check(Selector, Predicate),
}
struct Selector(Vec<Segment>);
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
    pub(super) fn matches(&self, message: &str) -> bool {
        serde_json::from_str::<Value>(message)
            .is_ok_and(|value| value.is_object() && self.0.matches(&value))
    }
}
impl Condition {
    fn matches(&self, root: &Value) -> bool {
        match self {
            Self::And(parts) => parts.iter().all(|part| part.matches(root)),
            Self::Or(parts) => parts.iter().any(|part| part.matches(root)),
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
        let matched = match self {
            Self::Text(pattern) => wildcard(&text, pattern),
            Self::Regex(regex) => regex.is_match(&text),
            Self::Number(..) => unreachable!(),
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
            if !matches!(op, Operator::Eq | Operator::Ne) && !matches!(literal, Literal::Number(..))
            {
                return Err(invalid("Ordering requires a numeric literal"));
            }
            Predicate::Compare(op, literal)
        };
        Ok(Condition::Check(selector, predicate))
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
        let text = self.take(|c| !c.is_whitespace() && !"&|)}".contains(c));
        static NUMBER: OnceLock<regex::Regex> = OnceLock::new();
        if NUMBER
            .get_or_init(|| {
                regex::Regex::new(r"^[+-]?(?:[0-9]+\.?[0-9]*|\.[0-9]+)(?:[eE][+-]?[0-9]+)?$")
                    .expect("numeric grammar")
            })
            .is_match(&text)
        {
            if let Some((_, exponent)) = text.split_once(['e', 'E']) {
                exponent
                    .parse::<i32>()
                    .map_err(|_| invalid("Numeric exponent is out of range"))?;
            }
            let number =
                BigDecimal::from_str(&text).map_err(|_| invalid("Invalid numeric literal"))?;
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
