use super::{
    Table, condition,
    expressions::{self, Operand, Parser, Part, Path},
    invalid, key, stored, values,
};
use crate::Error;
use bigdecimal::BigDecimal;
use rusqlite::{Connection, params};
use serde_json::{Map, Value, json};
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
    let operations = if let Some(updates) = input.get("AttributeUpdates") {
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
                name.clone(),
                action.to_owned(),
                change.get("Value").cloned(),
            ));
        }
        operations
    } else {
        expression(input, &item)?
    };
    let mut changed = BTreeSet::new();
    for (name, action, value) in operations {
        if primary.get(&name).is_some() {
            return Err(invalid("Primary key attributes cannot be updated"));
        }
        if !changed.insert(name.clone()) {
            return Err(invalid("Update paths overlap"));
        }
        let value = if let Some(value) = value {
            let mut normalized = json!({&name:value});
            values::item(&mut normalized)?;
            Some(normalized[&name].clone())
        } else {
            None
        };
        let attributes = item.as_object_mut().expect("stored attribute map");
        match action.as_str() {
            "SET" => {
                attributes.insert(name, value.ok_or_else(|| invalid("PUT requires a value"))?);
            }
            "REMOVE" => {
                attributes.remove(&name);
            }
            "ADD" | "DELETE" => {
                let value = value.ok_or_else(|| invalid("ADD and DELETE require a value"))?;
                let (kind, operand) = value
                    .as_object()
                    .expect("validated attribute")
                    .iter()
                    .next()
                    .expect("one type");
                let previous = attributes.get(&name);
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
                    attributes.insert(name, json!({"N":values::number(&sum.to_string())?}));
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
                        attributes.remove(&name);
                    } else {
                        attributes.insert(name, json!({kind:set}));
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
            let selected: Map<String, Value> = changed
                .iter()
                .filter_map(|name| {
                    source
                        .and_then(|value| value.get(name))
                        .map(|value| (name.clone(), value.clone()))
                })
                .collect();
            if selected.is_empty() {
                None
            } else {
                Some(Value::Object(selected))
            }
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

fn expression(
    input: &Value,
    original: &Value,
) -> Result<Vec<(String, String, Option<Value>)>, Error> {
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
            let [Part::Name(name)] = path.as_slice() else {
                return Err(Error::unsupported("Nested update paths"));
            };
            let value = match action.as_str() {
                "SET" => {
                    parser.expect("=")?;
                    let left = ValueExpression::parse(&mut parser, 0)?;
                    let value = if matches!(parser.peek(), Some("+" | "-")) {
                        let operator = parser.take()?;
                        let right = ValueExpression::parse(&mut parser, 0)?;
                        let left = left.evaluate(original)?;
                        let right = right.evaluate(original)?;
                        let (Some(left), Some(right)) = (left["N"].as_str(), right["N"].as_str())
                        else {
                            return Err(invalid("Arithmetic operands must be numbers"));
                        };
                        let left = BigDecimal::from_str(left).expect("validated number");
                        let right = BigDecimal::from_str(right).expect("validated number");
                        let result = if operator == "+" {
                            left + right
                        } else {
                            left - right
                        };
                        json!({"N":values::number(&result.to_string())?})
                    } else {
                        left.evaluate(original)?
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
                    Some(value)
                }
                "REMOVE" => None,
                _ => unreachable!("validated clause"),
            };
            operations.push((name.clone(), action.clone(), value));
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
