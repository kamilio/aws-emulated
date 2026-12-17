use super::*;
pub(super) enum Expression {
    All,
    Flag(String),
    Group(String, String),
    Service(String),
    Compare(String, String, Value),
    Not(Box<Self>),
    And(Box<Self>, Box<Self>),
    Or(Box<Self>, Box<Self>),
}
impl Expression {
    pub(super) fn needs_groups(&self) -> bool {
        match self {
            Self::Group(..) => true,
            Self::Not(v) => v.needs_groups(),
            Self::And(a, b) | Self::Or(a, b) => a.needs_groups() || b.needs_groups(),
            _ => false,
        }
    }
    pub(super) fn matches(&self, summary: &Value) -> bool {
        match self {
            Self::All => true,
            Self::Group(field, value) => summary["_Groups"]
                .as_array()
                .is_some_and(|rows| rows.iter().any(|row| row[field] == *value)),
            Self::Flag(flag) => match flag.as_str() {
                "error" => summary["HasError"] == true,
                "fault" => summary["HasFault"] == true,
                "throttle" => summary["HasThrottle"] == true,
                _ => !["HasError", "HasFault", "HasThrottle"]
                    .iter()
                    .any(|key| summary[*key] == true),
            },
            Self::Service(name) => summary["ServiceIds"]
                .as_array()
                .is_some_and(|items| items.iter().any(|v| v["Name"] == *name)),
            Self::Not(value) => !value.matches(summary),
            Self::And(a, b) => a.matches(summary) && b.matches(summary),
            Self::Or(a, b) => a.matches(summary) || b.matches(summary),
            Self::Compare(field, op, expected) => {
                let actual=match field.as_str(){"duration"|"responsetime"=>Some(&summary["Duration"]),"http.status"=>summary["Http"].get("HttpStatus"),_=>summary["Annotations"][field.strip_prefix("annotation.").expect("annotation")][0]["AnnotationValue"].as_object().and_then(|v|v.values().next())};
                let Some(actual) = actual else { return false };
                if actual.is_null() {
                    return false;
                }
                if let (Some(a), Some(b)) = (actual.as_f64(), expected.as_f64()) {
                    match op.as_str() {
                        "=" => a == b,
                        "!=" => a != b,
                        "<" => a < b,
                        "<=" => a <= b,
                        ">" => a > b,
                        ">=" => a >= b,
                        _ => false,
                    }
                } else {
                    match op.as_str() {
                        "=" => actual == expected,
                        "!=" => actual != expected,
                        _ => false,
                    }
                }
            }
        }
    }
}
struct Parser {
    tokens: Vec<String>,
    position: usize,
}
impl Parser {
    fn take(&mut self) -> Result<String, Error> {
        let value = self
            .tokens
            .get(self.position)
            .cloned()
            .ok_or_else(|| invalid("Incomplete X-Ray filter expression"))?;
        self.position += 1;
        Ok(value)
    }
    fn keyword(&mut self, value: &str) -> bool {
        if self
            .tokens
            .get(self.position)
            .is_some_and(|v| v.eq_ignore_ascii_case(value))
        {
            self.position += 1;
            true
        } else {
            false
        }
    }
    fn expect(&mut self, value: &str) -> Result<(), Error> {
        if self.take()? != value {
            return Err(invalid(format!("Expected '{value}' in filter expression")));
        }
        Ok(())
    }
    fn or(&mut self, depth: usize) -> Result<Expression, Error> {
        let mut left = self.and(depth)?;
        while self.keyword("OR") {
            left = Expression::Or(Box::new(left), Box::new(self.and(depth)?))
        }
        Ok(left)
    }
    fn and(&mut self, depth: usize) -> Result<Expression, Error> {
        let mut left = self.unary(depth)?;
        while self.keyword("AND") {
            left = Expression::And(Box::new(left), Box::new(self.unary(depth)?))
        }
        Ok(left)
    }
    fn unary(&mut self, depth: usize) -> Result<Expression, Error> {
        if depth > 64 {
            return Err(invalid("Filter expression nesting exceeds 64 levels"));
        }
        if self.keyword("NOT") || self.keyword("!") {
            return Ok(Expression::Not(Box::new(self.unary(depth + 1)?)));
        }
        if self.keyword("(") {
            let value = self.or(depth + 1)?;
            self.expect(")")?;
            return Ok(value);
        }
        let field = self.take()?;
        if matches!(field.as_str(), "ok" | "error" | "fault" | "throttle") {
            let flag = Expression::Flag(field);
            if self.keyword("=") {
                return match self.take()?.as_str() {
                    "true" => Ok(flag),
                    "false" => Ok(Expression::Not(Box::new(flag))),
                    _ => Err(invalid("Flags require true or false")),
                };
            }
            return Ok(flag);
        }
        if field == "service" {
            self.expect("(")?;
            let value: Value = serde_json::from_str(&self.take()?)
                .map_err(|_| invalid("service requires a quoted name"))?;
            let name = value
                .as_str()
                .ok_or_else(|| invalid("service requires a quoted name"))?
                .to_owned();
            self.expect(")")?;
            return Ok(Expression::Service(name));
        }
        if matches!(field.as_str(), "group.name" | "group.arn") {
            self.expect("=")?;
            let value: Value = serde_json::from_str(&self.take()?)
                .map_err(|_| invalid("Group filters require a quoted name or ARN"))?;
            return Ok(Expression::Group(
                field[6..].to_owned(),
                value
                    .as_str()
                    .ok_or_else(|| invalid("Group filters require a string"))?
                    .to_owned(),
            ));
        }
        if !matches!(field.as_str(), "duration" | "responsetime" | "http.status")
            && !field
                .strip_prefix("annotation.")
                .is_some_and(|s| !s.is_empty())
        {
            return Err(invalid(format!(
                "Unsupported X-Ray filter predicate: {field}"
            )));
        }
        let op = self.take()?;
        if !matches!(op.as_str(), "=" | "!=" | "<" | "<=" | ">" | ">=") {
            return Err(invalid("Expected a comparison operator"));
        }
        let raw = self.take()?;
        let expected = if raw.starts_with('"') {
            serde_json::from_str::<Value>(&raw)
                .map_err(|_| invalid("Invalid quoted filter value"))?
        } else if raw == "true" || raw == "false" {
            json!(raw == "true")
        } else if let Ok(value) = raw.parse::<f64>() {
            if !value.is_finite() {
                return Err(invalid("Filter numbers must be finite"));
            }
            json!(value)
        } else {
            json!(raw)
        };
        if !field.starts_with("annotation.") && !expected.is_number() {
            return Err(invalid("Expected a numeric filter value"));
        }
        Ok(Expression::Compare(field, op, expected))
    }
}
pub(super) fn parse(source: &str) -> Result<Expression, Error> {
    if source.len() > 2048 {
        return Err(invalid("FilterExpression exceeds 2048 bytes"));
    }
    let mut tokens = Vec::new();
    let bytes = source.as_bytes();
    let mut pos = 0;
    while pos < bytes.len() {
        if bytes[pos].is_ascii_whitespace() {
            pos += 1;
            continue;
        }
        let start = pos;
        match bytes[pos] {
            b'"' => {
                pos += 1;
                let mut closed = false;
                while pos < bytes.len() {
                    if bytes[pos] == b'\\' {
                        pos += 2;
                        continue;
                    }
                    if bytes[pos] == b'"' {
                        pos += 1;
                        closed = true;
                        break;
                    }
                    pos += 1
                }
                if !closed {
                    return Err(invalid("Unterminated filter string"));
                }
            }
            b'(' | b')' | b',' => pos += 1,
            b'!' | b'=' | b'<' | b'>' => {
                pos += 1;
                if bytes.get(pos) == Some(&b'=') {
                    pos += 1
                }
            }
            _ => {
                while pos < bytes.len()
                    && !bytes[pos].is_ascii_whitespace()
                    && !b"()\",!<>=".contains(&bytes[pos])
                {
                    pos += 1
                }
            }
        }
        tokens.push(source[start..pos].to_owned());
        if tokens.len() > 512 {
            return Err(invalid("Filter expression is too complex"));
        }
    }
    if tokens.is_empty() {
        return Ok(Expression::All);
    }
    let mut parser = Parser {
        tokens,
        position: 0,
    };
    let expression = parser.or(0)?;
    if parser.position != parser.tokens.len() {
        return Err(invalid("Unexpected token after X-Ray filter expression"));
    }
    Ok(expression)
}
