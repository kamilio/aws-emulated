use super::{invalid, values};
use crate::Error;
use base64::{Engine, engine::general_purpose::STANDARD};
use bigdecimal::BigDecimal;
use serde_json::{Value, json};
use std::{borrow::Cow, cmp::Ordering, str::FromStr};

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Part {
    Name(String),
    Index(usize),
}
pub(super) type Path = Vec<Part>;

#[derive(Clone, Debug)]
pub(super) enum Operand {
    Path(Path),
    Literal(Value),
    Size(Path),
}
#[derive(Clone, Debug)]
pub(super) enum Condition {
    And(Box<Self>, Box<Self>),
    Or(Box<Self>, Box<Self>),
    Not(Box<Self>),
    Compare(Operand, String, Operand),
    Between(Operand, Operand, Operand),
    In(Operand, Vec<Operand>),
    Function(String, Vec<Operand>),
}

pub(super) fn parse(input: &Value, field: &str) -> Result<Option<Condition>, Error> {
    let Some(source) = input.get(field) else {
        return Ok(None);
    };
    let mut parser = Parser::new(
        source
            .as_str()
            .ok_or_else(|| invalid("Expression must be a string"))?,
        input,
    )?;
    let condition = parser.or()?;
    if parser.position != parser.tokens.len() {
        return Err(invalid("Unexpected expression token"));
    }
    Ok(Some(condition))
}

pub(super) fn validate_bindings(input: &Value, fields: &[&str]) -> Result<(), Error> {
    let mut used = std::collections::BTreeSet::new();
    for field in fields {
        if let Some(source) = input.get(field) {
            let mut parser = Parser::new(
                source
                    .as_str()
                    .ok_or_else(|| invalid("Expression must be a string"))?,
                input,
            )?;
            while parser.peek().is_some() {
                let token = parser.take()?;
                if token.starts_with(['#', ':']) {
                    used.insert(token);
                }
            }
        }
    }
    for (field, prefix) in [
        ("ExpressionAttributeNames", '#'),
        ("ExpressionAttributeValues", ':'),
    ] {
        if let Some(map) = input.get(field) {
            let map = map
                .as_object()
                .filter(|map| !map.is_empty())
                .ok_or_else(|| invalid(format!("{field} must be a nonempty map")))?;
            for key in map.keys() {
                if !key.starts_with(prefix)
                    || key.len() < 2
                    || !key[1..]
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
                {
                    return Err(invalid(format!("Invalid expression placeholder {key}")));
                }
                if !used.contains(key) {
                    return Err(invalid(format!(
                        "Value provided in {field} unused in expressions: {key}"
                    )));
                }
            }
        }
    }
    Ok(())
}

pub(super) struct Parser<'a> {
    tokens: Vec<String>,
    position: usize,
    depth: usize,
    input: &'a Value,
}
impl<'a> Parser<'a> {
    pub(super) fn new(source: &str, input: &'a Value) -> Result<Self, Error> {
        if source.is_empty() || source.len() > 4096 {
            return Err(invalid("Expressions must contain 1 to 4096 bytes"));
        }
        let mut tokens = Vec::new();
        let mut chars = source.chars().peekable();
        while let Some(c) = chars.next() {
            if c.is_whitespace() {
                continue;
            }
            if c.is_ascii_alphanumeric() || matches!(c, '_' | '#' | ':') {
                let mut word = c.to_string();
                while chars
                    .peek()
                    .is_some_and(|c| c.is_ascii_alphanumeric() || *c == '_')
                {
                    word.push(chars.next().expect("peeked character"));
                }
                tokens.push(word);
            } else if "()[],.=<>+-".contains(c) {
                let mut operator = c.to_string();
                if matches!(c, '<' | '>')
                    && chars
                        .peek()
                        .is_some_and(|next| *next == '=' || (c == '<' && *next == '>'))
                {
                    operator.push(chars.next().expect("peeked character"));
                }
                tokens.push(operator);
            } else {
                return Err(invalid("Invalid character in expression"));
            }
        }
        Ok(Self {
            tokens,
            position: 0,
            depth: 0,
            input,
        })
    }
    pub(super) fn peek(&self) -> Option<&str> {
        self.tokens.get(self.position).map(String::as_str)
    }
    pub(super) fn take(&mut self) -> Result<String, Error> {
        let token = self
            .tokens
            .get(self.position)
            .cloned()
            .ok_or_else(|| invalid("Incomplete expression"))?;
        self.position += 1;
        Ok(token)
    }
    pub(super) fn accept(&mut self, token: &str) -> bool {
        if self.peek() == Some(token) {
            self.position += 1;
            true
        } else {
            false
        }
    }
    pub(super) fn expect(&mut self, token: &str) -> Result<(), Error> {
        if self.accept(token) {
            Ok(())
        } else {
            Err(invalid(format!("Expected {token} in expression")))
        }
    }
    fn or(&mut self) -> Result<Condition, Error> {
        let mut node = self.and()?;
        while self.accept("OR") {
            node = Condition::Or(Box::new(node), Box::new(self.and()?));
        }
        Ok(node)
    }
    fn and(&mut self) -> Result<Condition, Error> {
        let mut node = self.primary()?;
        while self.accept("AND") {
            node = Condition::And(Box::new(node), Box::new(self.primary()?));
        }
        Ok(node)
    }
    fn primary(&mut self) -> Result<Condition, Error> {
        if self.depth >= 128 {
            return Err(invalid("Expression nesting is too deep"));
        }
        self.depth += 1;
        let result = self.primary_inner();
        self.depth -= 1;
        result
    }
    fn primary_inner(&mut self) -> Result<Condition, Error> {
        if self.accept("NOT") {
            return Ok(Condition::Not(Box::new(self.primary()?)));
        }
        if self.accept("(") {
            let node = self.or()?;
            self.expect(")")?;
            return Ok(node);
        }
        self.predicate()
    }
    // Keep predicate temporaries out of recursive parenthesis/NOT frames.
    fn predicate(&mut self) -> Result<Condition, Error> {
        if self.peek().is_some_and(|name| {
            matches!(
                name,
                "attribute_exists"
                    | "attribute_not_exists"
                    | "attribute_type"
                    | "begins_with"
                    | "contains"
            )
        }) && self
            .tokens
            .get(self.position + 1)
            .is_some_and(|token| token == "(")
        {
            let function = self.take()?;
            self.expect("(")?;
            let mut arguments = vec![self.operand()?];
            while self.accept(",") {
                arguments.push(self.operand()?);
            }
            self.expect(")")?;
            let expected = if matches!(
                function.as_str(),
                "attribute_exists" | "attribute_not_exists"
            ) {
                1
            } else {
                2
            };
            if arguments.len() != expected || !matches!(arguments[0], Operand::Path(_)) {
                return Err(invalid("Invalid condition function arguments"));
            }
            if function == "contains"
                && let (Operand::Path(left), Operand::Path(right)) = (&arguments[0], &arguments[1])
                && left == right
            {
                return Err(invalid("contains requires distinct operands"));
            }
            if function == "attribute_type" {
                let Operand::Literal(value) = &arguments[1] else {
                    return Err(invalid("attribute_type requires a type placeholder"));
                };
                if !matches!(
                    value["S"].as_str(),
                    Some("S" | "N" | "B" | "SS" | "NS" | "BS" | "BOOL" | "NULL" | "L" | "M")
                ) {
                    return Err(invalid("Invalid attribute type operand"));
                }
            }
            if function == "begins_with"
                && let Operand::Literal(value) = &arguments[1]
                && value.get("S").is_none()
                && value.get("B").is_none()
            {
                return Err(invalid("begins_with requires a string or binary operand"));
            }
            return Ok(Condition::Function(function, arguments));
        }
        let left = self.operand()?;
        let operator = self.take()?;
        match operator.as_str() {
            "=" | "<>" | "<" | "<=" | ">" | ">=" => {
                Ok(Condition::Compare(left, operator, self.operand()?))
            }
            "BETWEEN" => {
                let low = self.operand()?;
                self.expect("AND")?;
                Ok(Condition::Between(left, low, self.operand()?))
            }
            "IN" => {
                self.expect("(")?;
                let mut values = vec![self.operand()?];
                while self.accept(",") {
                    values.push(self.operand()?);
                    if values.len() > 100 {
                        return Err(invalid("IN supports at most 100 operands"));
                    }
                }
                self.expect(")")?;
                Ok(Condition::In(left, values))
            }
            _ => Err(invalid("Invalid comparison operator")),
        }
    }
    pub(super) fn operand(&mut self) -> Result<Operand, Error> {
        if self.peek().is_some_and(|token| token.starts_with(':')) {
            let token = self.take()?;
            if token.len() == 1 {
                return Err(invalid("Invalid value placeholder"));
            }
            let value = self.input["ExpressionAttributeValues"]
                .get(&token)
                .ok_or_else(|| invalid(format!("Undefined expression value {token}")))?;
            let mut item = json!({"value":value});
            values::item(&mut item)?;
            return Ok(Operand::Literal(item["value"].clone()));
        }
        if self.accept("size") {
            self.expect("(")?;
            let path = self.path()?;
            self.expect(")")?;
            return Ok(Operand::Size(path));
        }
        Ok(Operand::Path(self.path()?))
    }
    pub(super) fn path(&mut self) -> Result<Path, Error> {
        let mut path = vec![Part::Name(self.name()?)];
        loop {
            if self.accept(".") {
                path.push(Part::Name(self.name()?));
            } else if self.accept("[") {
                let token = self.take()?;
                if !token.bytes().all(|b| b.is_ascii_digit()) {
                    return Err(invalid("List indices must be nonnegative integers"));
                }
                path.push(Part::Index(
                    token.parse().map_err(|_| invalid("Invalid list index"))?,
                ));
                self.expect("]")?;
            } else {
                break;
            }
            if path.len() > 33 {
                return Err(invalid("Document paths exceed 32 dereferences"));
            }
        }
        Ok(path)
    }
    fn name(&mut self) -> Result<String, Error> {
        let name = self.take()?;
        if let Some(alias) = name.strip_prefix('#') {
            if alias.is_empty() {
                return Err(invalid("Invalid attribute name placeholder"));
            }
            return self.input["ExpressionAttributeNames"][&name]
                .as_str()
                .filter(|value| !value.is_empty())
                .map(str::to_owned)
                .ok_or_else(|| invalid(format!("Undefined expression name {name}")));
        }
        if !name.bytes().next().is_some_and(|b| b.is_ascii_alphabetic())
            || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
        {
            return Err(invalid("Invalid document path"));
        }
        let upper = name.to_ascii_uppercase();
        if include_str!("reserved.txt")
            .lines()
            .any(|word| word == upper)
        {
            return Err(invalid(format!(
                "Attribute name is a reserved word: {name}"
            )));
        }
        Ok(name)
    }
}

pub(super) fn read<'a>(item: &'a Value, path: &[Part]) -> Option<&'a Value> {
    let (Part::Name(root), rest) = path.split_first()? else {
        return None;
    };
    let mut value = item.get(root)?;
    for part in rest {
        value = match part {
            Part::Name(name) => value.get("M")?.get(name)?,
            Part::Index(index) => value.get("L")?.as_array()?.get(*index)?,
        };
    }
    Some(value)
}
pub(super) fn projection_paths(input: &Value) -> Result<Option<Vec<Path>>, Error> {
    let Some(source) = input.get("ProjectionExpression") else {
        if let Some(attributes) = input.get("AttributesToGet") {
            let attributes = attributes
                .as_array()
                .filter(|names| !names.is_empty())
                .ok_or_else(|| invalid("AttributesToGet must be a nonempty list"))?;
            let paths = attributes
                .iter()
                .map(|name| {
                    name.as_str()
                        .filter(|name| !name.is_empty() && name.len() <= 65535)
                        .map(|name| vec![Part::Name(name.into())])
                        .ok_or_else(|| invalid("Invalid attribute name in AttributesToGet"))
                })
                .collect::<Result<Vec<_>, _>>()?;
            validate_paths(&paths)?;
            return Ok(Some(paths));
        }
        return Ok(None);
    };
    let mut parser = Parser::new(
        source
            .as_str()
            .ok_or_else(|| invalid("ProjectionExpression must be a string"))?,
        input,
    )?;
    let mut paths = vec![parser.path()?];
    while parser.accept(",") {
        paths.push(parser.path()?);
    }
    if parser.peek().is_some() {
        return Err(invalid("Unexpected projection expression token"));
    }
    validate_paths(&paths)?;
    Ok(Some(paths))
}

pub(super) fn validate_paths(paths: &[Path]) -> Result<(), Error> {
    for (index, path) in paths.iter().enumerate() {
        if paths[..index]
            .iter()
            .any(|other| path.starts_with(other) || other.starts_with(path))
        {
            return Err(invalid("Document paths overlap"));
        }
    }
    Ok(())
}

pub(super) fn project(item: &Value, paths: &[Path]) -> Value {
    fn selected(value: &Value, paths: &[&[Part]]) -> Option<Value> {
        if paths.is_empty() {
            return None;
        }
        if paths.iter().any(|path| path.is_empty()) {
            return Some(value.clone());
        }
        if let Some(map) = value["M"].as_object() {
            let selected: serde_json::Map<String, Value> = map
                .iter()
                .filter_map(|(name, value)| {
                    let tails: Vec<_> = paths
                        .iter()
                        .filter_map(|path| match path.split_first() {
                            Some((Part::Name(part), tail)) if part == name => Some(tail),
                            _ => None,
                        })
                        .collect();
                    selected(value, &tails).map(|value| (name.clone(), value))
                })
                .collect();
            return (!selected.is_empty()).then(|| json!({"M": selected}));
        }
        if let Some(list) = value["L"].as_array() {
            let selected: Vec<_> = list
                .iter()
                .enumerate()
                .filter_map(|(index, value)| {
                    let tails: Vec<_> = paths
                        .iter()
                        .filter_map(|path| match path.split_first() {
                            Some((Part::Index(part), tail)) if *part == index => Some(tail),
                            _ => None,
                        })
                        .collect();
                    selected(value, &tails)
                })
                .collect();
            return (!selected.is_empty()).then(|| json!({"L": selected}));
        }
        None
    }
    let mut result = serde_json::Map::new();
    if let Some(attributes) = item.as_object() {
        for (name, value) in attributes {
            let tails: Vec<_> = paths
                .iter()
                .filter_map(|path| match path.split_first() {
                    Some((Part::Name(part), tail)) if part == name => Some(tail),
                    _ => None,
                })
                .collect();
            if let Some(value) = selected(value, &tails) {
                result.insert(name.clone(), value);
            }
        }
    }
    Value::Object(result)
}

impl Operand {
    fn value<'a>(&'a self, item: &'a Value) -> Option<Cow<'a, Value>> {
        match self {
            Self::Path(path) => read(item, path).map(Cow::Borrowed),
            Self::Literal(value) => Some(Cow::Borrowed(value)),
            Self::Size(path) => {
                let value = read(item, path)?;
                let size = if let Some(s) = value["S"].as_str() {
                    s.len()
                } else if let Some(b) = value["B"].as_str() {
                    STANDARD.decode(b).ok()?.len()
                } else if let Some(map) = value["M"].as_object() {
                    map.len()
                } else {
                    ["L", "SS", "NS", "BS"]
                        .iter()
                        .find_map(|kind| value[kind].as_array().map(Vec::len))?
                };
                Some(Cow::Owned(json!({"N":size.to_string()})))
            }
        }
    }
}
pub(super) fn compare(left: &Value, right: &Value) -> Option<Ordering> {
    if let (Some(left), Some(right)) = (left["S"].as_str(), right["S"].as_str()) {
        return Some(left.cmp(right));
    }
    if let (Some(left), Some(right)) = (left["N"].as_str(), right["N"].as_str()) {
        return Some(
            BigDecimal::from_str(left)
                .ok()?
                .cmp(&BigDecimal::from_str(right).ok()?),
        );
    }
    if let (Some(left), Some(right)) = (left["B"].as_str(), right["B"].as_str()) {
        return Some(
            STANDARD
                .decode(left)
                .ok()?
                .cmp(&STANDARD.decode(right).ok()?),
        );
    }
    None
}
pub(super) fn equal(left: &Value, right: &Value) -> bool {
    if let Some(order) = compare(left, right) {
        return order == Ordering::Equal;
    }
    for kind in ["SS", "NS", "BS"] {
        if let (Some(left), Some(right)) = (left[kind].as_array(), right[kind].as_array()) {
            return left.len() == right.len() && left.iter().all(|item| right.contains(item));
        }
    }
    if let (Some(left), Some(right)) = (left["L"].as_array(), right["L"].as_array()) {
        return left.len() == right.len()
            && left
                .iter()
                .zip(right)
                .all(|(left, right)| equal(left, right));
    }
    if let (Some(left), Some(right)) = (left["M"].as_object(), right["M"].as_object()) {
        return left.len() == right.len()
            && left
                .iter()
                .all(|(key, value)| right.get(key).is_some_and(|other| equal(value, other)));
    }
    left == right
}
impl Condition {
    pub(super) fn evaluate(&self, item: &Value) -> bool {
        match self {
            Self::And(left, right) => left.evaluate(item) && right.evaluate(item),
            Self::Or(left, right) => left.evaluate(item) || right.evaluate(item),
            Self::Not(node) => !node.evaluate(item),
            Self::Compare(left, operator, right) => {
                let (Some(left), Some(right)) = (left.value(item), right.value(item)) else {
                    return false;
                };
                match operator.as_str() {
                    "=" => equal(&left, &right),
                    "<>" => !equal(&left, &right),
                    "<" => compare(&left, &right) == Some(Ordering::Less),
                    ">" => compare(&left, &right) == Some(Ordering::Greater),
                    "<=" => compare(&left, &right).is_some_and(|order| order != Ordering::Greater),
                    ">=" => compare(&left, &right).is_some_and(|order| order != Ordering::Less),
                    _ => false,
                }
            }
            Self::Between(value, low, high) => {
                let (Some(value), Some(low), Some(high)) =
                    (value.value(item), low.value(item), high.value(item))
                else {
                    return false;
                };
                compare(&value, &low).is_some_and(|order| order != Ordering::Less)
                    && compare(&value, &high).is_some_and(|order| order != Ordering::Greater)
            }
            Self::In(value, options) => value.value(item).is_some_and(|value| {
                options.iter().any(|option| {
                    option
                        .value(item)
                        .is_some_and(|option| equal(&value, &option))
                })
            }),
            Self::Function(name, args) => {
                let left = args[0].value(item);
                if name == "attribute_exists" {
                    return left.is_some();
                }
                if name == "attribute_not_exists" {
                    return left.is_none();
                }
                let (Some(left), Some(right)) = (left, args[1].value(item)) else {
                    return false;
                };
                match name.as_str() {
                    "attribute_type" => right["S"]
                        .as_str()
                        .is_some_and(|kind| left.get(kind).is_some()),
                    "begins_with" => {
                        if let (Some(left), Some(right)) = (left["S"].as_str(), right["S"].as_str())
                        {
                            left.starts_with(right)
                        } else if let (Some(left), Some(right)) =
                            (left["B"].as_str(), right["B"].as_str())
                        {
                            STANDARD
                                .decode(left)
                                .ok()
                                .zip(STANDARD.decode(right).ok())
                                .is_some_and(|(left, right)| left.starts_with(&right))
                        } else {
                            false
                        }
                    }
                    "contains" | "legacy_contains" => {
                        if name == "legacy_contains"
                            && let (Some(left), Some(right)) =
                                (left["B"].as_str(), right["B"].as_str())
                        {
                            return STANDARD
                                .decode(left)
                                .ok()
                                .zip(STANDARD.decode(right).ok())
                                .is_some_and(|(left, right)| {
                                    right.is_empty()
                                        || left.windows(right.len()).any(|part| part == right)
                                });
                        }
                        if let (Some(left), Some(right)) = (left["S"].as_str(), right["S"].as_str())
                        {
                            return left.contains(right);
                        }
                        if let Some(values) = left["L"].as_array() {
                            return values.iter().any(|value| equal(value, &right));
                        }
                        for (set, scalar) in [("SS", "S"), ("NS", "N"), ("BS", "B")] {
                            if let (Some(values), Some(value)) =
                                (left[set].as_array(), right.get(scalar))
                            {
                                return values.contains(value);
                            }
                        }
                        false
                    }
                    _ => false,
                }
            }
        }
    }
}
