use super::{
    Table, condition,
    expressions::{self, Operand, Parser, Part, Path},
    invalid, key, stored, values,
};
use crate::Error;
use bigdecimal::BigDecimal;
use rusqlite::{Connection, params};
use serde_json::{Value, json};
use std::{collections::BTreeSet, str::FromStr};

pub(super) fn handle(db: &Connection, table: &Table, input: &Value) -> Result<Value, Error> {
    let mut primary = input["Key"].clone();
    values::item(&mut primary)?;
    let key = key(table, &primary, true)?;
    let mut old = stored(db, table, &key)?;
    let old_size = old.as_mut().map(values::item).transpose()?.unwrap_or(0);
    let mut item = old.clone().unwrap_or(primary.clone());
    let return_values = input["ReturnValues"].as_str().unwrap_or("NONE");
    if !matches!(
        return_values,
        "NONE" | "ALL_OLD" | "ALL_NEW" | "UPDATED_OLD" | "UPDATED_NEW"
    ) {
        return Err(invalid("Invalid ReturnValues"));
    }
    let capacity = input["ReturnConsumedCapacity"].as_str().unwrap_or("NONE");
    if !matches!(capacity, "NONE" | "TOTAL" | "INDEXES") {
        return Err(invalid("Invalid ReturnConsumedCapacity"));
    }
    let mut operations = if let Some(updates) = input.get("AttributeUpdates") {
        if input.get("UpdateExpression").is_some() {
            return Err(invalid(
                "AttributeUpdates and UpdateExpression cannot be combined",
            ));
        }
        let mut operations = Vec::new();
        for (name, change) in updates
            .as_object()
            .ok_or_else(|| invalid("AttributeUpdates must be a map"))?
        {
            let action = match change["Action"].as_str().unwrap_or("PUT") {
                "PUT" => "SET",
                "DELETE" if change.get("Value").is_none() => "REMOVE",
                "DELETE" => "DELETE",
                "ADD" => "ADD",
                _ => return Err(invalid("Invalid attribute update action")),
            };
            operations.push((
                vec![Part::Name(name.clone())],
                action.to_owned(),
                change.get("Value").cloned(),
            ));
        }
        operations
    } else {
        expression(input)?
            .into_iter()
            .map(|(path, action, value)| {
                Ok((
                    path,
                    action,
                    value.map(|value| value.evaluate(&item)).transpose()?,
                ))
            })
            .collect::<Result<Vec<_>, Error>>()?
    };
    let changed: Vec<_> = operations.iter().map(|(path, _, _)| path.clone()).collect();
    expressions::validate_paths(&changed)?;
    for (path, action, _) in &operations {
        let Part::Name(root) = &path[0] else {
            unreachable!("root name")
        };
        if primary.get(root).is_some() {
            return Err(invalid("Primary key attributes cannot be updated"));
        }
        if path.len() > 1 {
            if matches!(action.as_str(), "ADD" | "DELETE") {
                return Err(invalid("ADD and DELETE support only top-level attributes"));
            }
            let parent =
                expressions::read(&item, &path[..path.len() - 1]).ok_or_else(invalid_path)?;
            if !match path.last().expect("nonempty path") {
                Part::Name(_) => parent["M"].is_object(),
                Part::Index(_) => parent["L"].is_array(),
            } {
                return Err(invalid_path());
            }
        }
    }
    // Resolve all destinations against the original list indices: write first in
    // ascending index order (including appends), then remove from the end back.
    operations.sort_by(|(left, a, _), (right, b, _)| {
        (a == "REMOVE").cmp(&(b == "REMOVE")).then_with(|| {
            if a == "REMOVE" {
                right.cmp(left)
            } else {
                left.cmp(right)
            }
        })
    });
    for (path, action, value) in operations {
        let Part::Name(name) = &path[0] else {
            unreachable!("root name")
        };
        let value = if let Some(value) = value {
            let mut normalized = json!({name:value});
            values::item(&mut normalized)?;
            Some(normalized[name].clone())
        } else {
            None
        };
        match action.as_str() {
            "SET" => {
                write(
                    &mut item,
                    &path,
                    Some(value.ok_or_else(|| invalid("PUT requires a value"))?),
                )?;
            }
            "REMOVE" => {
                // An out-of-range removal must not erase an element appended by SET.
                if old
                    .as_ref()
                    .and_then(|item| expressions::read(item, &path))
                    .is_some()
                {
                    write(&mut item, &path, None)?;
                }
            }
            "ADD" | "DELETE" => {
                let attributes = item.as_object_mut().expect("stored attribute map");
                let value = value.ok_or_else(|| invalid("ADD and DELETE require a value"))?;
                let (kind, operand) = value
                    .as_object()
                    .expect("validated attribute")
                    .iter()
                    .next()
                    .expect("one type");
                let previous = attributes.get(name);
                if previous.is_some_and(|value| value.get(kind).is_none()) {
                    return Err(invalid("Update operand types do not match"));
                }
                if kind == "N" && action == "ADD" {
                    let left = previous
                        .and_then(|value| value["N"].as_str())
                        .unwrap_or("0");
                    let sum = BigDecimal::from_str(left).expect("stored number")
                        + BigDecimal::from_str(operand.as_str().expect("number"))
                            .expect("validated number");
                    attributes.insert(name.clone(), json!({"N":values::number(&sum.to_string())?}));
                } else if matches!(kind.as_str(), "SS" | "NS" | "BS") {
                    let mut set = previous
                        .map(|value| value[kind].as_array().expect("stored set").clone())
                        .unwrap_or_default();
                    let operand = operand.as_array().expect("validated set");
                    if action == "ADD" {
                        for value in operand {
                            if !set.contains(value) {
                                set.push(value.clone());
                            }
                        }
                    } else {
                        set.retain(|value| !operand.contains(value));
                    }
                    if set.is_empty() {
                        attributes.remove(name);
                    } else {
                        attributes.insert(name.clone(), json!({kind:set}));
                    }
                } else {
                    return Err(invalid(
                        "ADD supports numbers and sets; DELETE supports sets",
                    ));
                }
            }
            _ => unreachable!("validated operation"),
        }
    }
    let size = values::item(&mut item)?;
    super::indexes::validate_item(table, &item)?;
    condition(input, old.as_ref())?;
    db.execute("INSERT INTO dynamodb_items(table_id,key,item,size) VALUES(?1,?2,?3,?4) ON CONFLICT(table_id,key) DO UPDATE SET item=excluded.item,size=excluded.size",params![table.id,key,item.to_string(),size as i64])?;
    super::streams::emit(db, table, &key, old.as_ref(), Some(&item), false)?;
    super::insights::write(db,table,old.as_ref(),Some(&item),(size.max(old_size) as f64/1024.0).ceil().max(1.0))?;
    let mut result = json!({});
    let returned = match return_values {
        "ALL_OLD" => old,
        "ALL_NEW" => Some(item),
        "UPDATED_OLD" | "UPDATED_NEW" => {
            let source = if return_values == "UPDATED_OLD" {
                old.as_ref()
            } else {
                Some(&item)
            };
            source
                .map(|source| expressions::project(source, &changed))
                .filter(|value| value.as_object().is_some_and(|value| !value.is_empty()))
        }
        _ => None,
    };
    if let Some(returned) = returned {
        result["Attributes"] = returned;
    }
    if capacity != "NONE" {
        result["ConsumedCapacity"] = json!({"TableName":table.description["TableName"],"CapacityUnits":(size.max(old_size) as f64/1024.0).ceil().max(1.0)});
    }
    Ok(result)
}

fn invalid_path() -> Error {
    invalid("The document path provided in the update expression is invalid for update")
}

fn write(item: &mut Value, path: &[Part], value: Option<Value>) -> Result<(), Error> {
    let (Part::Name(root), rest) = path.split_first().expect("nonempty path") else {
        unreachable!("root name")
    };
    if rest.is_empty() {
        let attributes = item.as_object_mut().expect("attribute map");
        if let Some(value) = value {
            attributes.insert(root.clone(), value);
        } else {
            attributes.remove(root);
        }
        return Ok(());
    }
    let mut parent = item.get_mut(root).ok_or_else(invalid_path)?;
    for part in &rest[..rest.len() - 1] {
        parent = match part {
            Part::Name(name) => parent.get_mut("M").and_then(|map| map.get_mut(name)),
            Part::Index(index) => parent
                .get_mut("L")
                .and_then(Value::as_array_mut)
                .and_then(|list| list.get_mut(*index)),
        }
        .ok_or_else(invalid_path)?;
    }
    match rest.last().expect("nested path") {
        Part::Name(name) => {
            let map = parent
                .get_mut("M")
                .and_then(Value::as_object_mut)
                .ok_or_else(invalid_path)?;
            if let Some(value) = value {
                map.insert(name.clone(), value);
            } else {
                map.remove(name);
            }
        }
        Part::Index(index) => {
            let list = parent
                .get_mut("L")
                .and_then(Value::as_array_mut)
                .ok_or_else(invalid_path)?;
            if let Some(value) = value {
                if *index < list.len() {
                    list[*index] = value;
                } else {
                    list.push(value);
                }
            } else if *index < list.len() {
                list.remove(*index);
            }
        }
    }
    Ok(())
}

pub(super) fn validate(input: &Value) -> Result<(), Error> {
    let operations = expression(input)?;
    expressions::validate_paths(
        &operations
            .into_iter()
            .map(|(path, _, _)| path)
            .collect::<Vec<_>>(),
    )
}

pub(super) fn attributes(input: &Value, names: &mut BTreeSet<String>) -> Result<(), Error> {
    fn path(path: &Path, names: &mut BTreeSet<String>) {
        if let Some(Part::Name(name)) = path.first() { names.insert(name.clone()); }
    }
    fn value(operand: &ValueExpression, names: &mut BTreeSet<String>) {
        match operand {
            ValueExpression::Path(p) => path(p, names),
            ValueExpression::IfNotExists(p, fallback) => { path(p, names); value(fallback, names); }
            ValueExpression::ListAppend(a,b) | ValueExpression::Arithmetic(a,_,b) => { value(a,names); value(b,names); }
            ValueExpression::Literal(_) => {}
        }
    }
    for (p, _, operand) in expression(input)? {
        path(&p, names);
        if let Some(operand) = operand { value(&operand, names); }
    }
    Ok(())
}

fn expression(input: &Value) -> Result<Vec<(Path, String, Option<ValueExpression>)>, Error> {
    let source = input["UpdateExpression"]
        .as_str()
        .ok_or_else(|| invalid("UpdateExpression or AttributeUpdates is required"))?;
    let mut parser = Parser::new(source, input)?;
    let mut seen = BTreeSet::new();
    let mut operations = Vec::new();
    let clause = |value: &str| matches!(value, "SET" | "REMOVE" | "ADD" | "DELETE");
    while parser.peek().is_some() {
        let action = parser.take()?;
        if !clause(&action) || !seen.insert(action.clone()) {
            return Err(invalid("Invalid or repeated update clause"));
        }
        loop {
            let path = parser.path()?;
            let value = match action.as_str() {
                "SET" => {
                    parser.expect("=")?;
                    let left = ValueExpression::parse(&mut parser, 0)?;
                    let value = if matches!(parser.peek(), Some("+" | "-")) {
                        let operator = parser.take()?;
                        let right = ValueExpression::parse(&mut parser, 0)?;
                        ValueExpression::Arithmetic(Box::new(left), operator, Box::new(right))
                    } else {
                        left
                    };
                    Some(value)
                }
                "ADD" | "DELETE" => {
                    if !parser.peek().is_some_and(|token| token.starts_with(':')) {
                        return Err(invalid("ADD and DELETE require a value placeholder"));
                    }
                    let Operand::Literal(value) = parser.operand()? else {
                        unreachable!("value placeholder")
                    };
                    Some(ValueExpression::Literal(value))
                }
                "REMOVE" => None,
                _ => unreachable!("validated clause"),
            };
            operations.push((path, action.clone(), value));
            if parser.accept(",") {
                continue;
            }
            if parser.peek().is_none_or(clause) {
                break;
            }
            return Err(invalid("Unexpected update expression token"));
        }
    }
    if operations.is_empty() {
        return Err(invalid("UpdateExpression must contain an action"));
    }
    Ok(operations)
}

enum ValueExpression {
    Literal(Value),
    Path(Path),
    IfNotExists(Path, Box<Self>),
    ListAppend(Box<Self>, Box<Self>),
    Arithmetic(Box<Self>, String, Box<Self>),
}
impl ValueExpression {
    fn parse(parser: &mut Parser<'_>, depth: usize) -> Result<Self, Error> {
        if depth >= 128 {
            return Err(invalid("Expression nesting is too deep"));
        }
        if parser.accept("if_not_exists") {
            parser.expect("(")?;
            let path = parser.path()?;
            parser.expect(",")?;
            let fallback = Self::parse(parser, depth + 1)?;
            parser.expect(")")?;
            return Ok(Self::IfNotExists(path, Box::new(fallback)));
        }
        if parser.accept("list_append") {
            parser.expect("(")?;
            let left = Self::parse(parser, depth + 1)?;
            parser.expect(",")?;
            let right = Self::parse(parser, depth + 1)?;
            parser.expect(")")?;
            return Ok(Self::ListAppend(Box::new(left), Box::new(right)));
        }
        match parser.operand()? {
            Operand::Literal(value) => Ok(Self::Literal(value)),
            Operand::Path(path) => Ok(Self::Path(path)),
            Operand::Size(_) => Err(invalid("size is not supported in update expressions")),
        }
    }

    fn evaluate(&self, original: &Value) -> Result<Value, Error> {
        match self {
            Self::Literal(value) => Ok(value.clone()),
            Self::Path(path) => expressions::read(original, path)
                .cloned()
                .ok_or_else(|| invalid("Update operand refers to a nonexistent attribute")),
            Self::IfNotExists(path, fallback) => match expressions::read(original, path) {
                Some(value) => Ok(value.clone()),
                None => fallback.evaluate(original),
            },
            Self::Arithmetic(left, operator, right) => {
                let left = left.evaluate(original)?;
                let right = right.evaluate(original)?;
                let (Some(left), Some(right)) = (left["N"].as_str(), right["N"].as_str()) else {
                    return Err(invalid("Arithmetic operands must be numbers"));
                };
                let left = BigDecimal::from_str(left).expect("validated number");
                let right = BigDecimal::from_str(right).expect("validated number");
                let result = if operator == "+" {
                    left + right
                } else {
                    left - right
                };
                Ok(json!({"N":values::number(&result.to_string())?}))
            }
            Self::ListAppend(left, right) => {
                let left = left.evaluate(original)?;
                let right = right.evaluate(original)?;
                let (Some(left), Some(right)) = (left["L"].as_array(), right["L"].as_array())
                else {
                    return Err(invalid("list_append operands must be lists"));
                };
                Ok(json!({"L":left.iter().chain(right).cloned().collect::<Vec<_>>()}))
            }
        }
    }
}
