use super::{
    expressions::{self, Condition, Operand, Part},
    invalid, values,
};
use crate::Error;
use serde_json::{Value, json};
use std::cmp::Ordering;

pub(super) fn validate_generation(input: &Value) -> Result<(), Error> {
    let legacy = [
        "Expected",
        "AttributeUpdates",
        "ConditionalOperator",
        "ScanFilter",
        "QueryFilter",
        "AttributesToGet",
    ];
    let expressions = [
        "ConditionExpression",
        "UpdateExpression",
        "FilterExpression",
        "ProjectionExpression",
        "KeyConditionExpression",
    ];
    if legacy.iter().any(|name| input.get(name).is_some())
        && expressions.iter().any(|name| input.get(name).is_some())
    {
        return Err(invalid("Cannot combine expression and legacy parameters"));
    }
    Ok(())
}

pub(super) fn conditions(input: &Value, field: &str) -> Result<Option<Condition>, Error> {
    let operator = input
        .get("ConditionalOperator")
        .map(|value| {
            value
                .as_str()
                .filter(|value| matches!(*value, "AND" | "OR"))
                .ok_or_else(|| invalid("ConditionalOperator must be AND or OR"))
        })
        .transpose()?;
    let Some(map) = input.get(field) else {
        if operator.is_some() {
            return Err(invalid(
                "ConditionalOperator requires at least two conditions",
            ));
        }
        return Ok(None);
    };
    let map = map
        .as_object()
        .ok_or_else(|| invalid(format!("{field} must be a map")))?;
    if operator.is_some() && map.len() < 2 {
        return Err(invalid(
            "ConditionalOperator requires at least two conditions",
        ));
    }
    let mut conditions = Vec::new();
    for (name, condition) in map {
        if name.is_empty() || name.len() > 65535 || !condition.is_object() {
            return Err(invalid("Invalid legacy condition"));
        }
        let path = Operand::Path(vec![Part::Name(name.clone())]);
        let value = condition.get("Value");
        let list = condition.get("AttributeValueList");
        let exists = condition
            .get("Exists")
            .map(|value| {
                value
                    .as_bool()
                    .ok_or_else(|| invalid("Exists must be a boolean"))
            })
            .transpose()?;
        let comparison = condition.get("ComparisonOperator");
        if field == "Expected" && comparison.is_none() {
            if list.is_some() {
                return Err(invalid("AttributeValueList requires ComparisonOperator"));
            }
            if exists == Some(false) {
                if value.is_some() {
                    return Err(invalid("Exists=false cannot be combined with Value"));
                }
                conditions.push(Condition::Function(
                    "attribute_not_exists".into(),
                    vec![path],
                ));
            } else {
                let value = value.ok_or_else(|| invalid("Exists=true requires Value"))?;
                conditions.push(Condition::Compare(path, "=".into(), literal(value)?));
            }
            continue;
        }
        let comparison = comparison
            .and_then(Value::as_str)
            .ok_or_else(|| invalid("ComparisonOperator is required"))?;
        if exists.is_some() || (field != "Expected" && value.is_some()) {
            return Err(invalid("Invalid legacy comparison parameters"));
        }
        let failure = |message: String| {
            invalid(format!(
                "1 validation error detected: One or more parameter values were invalid: {message}"
            ))
        };
        if value.is_some() && list.is_some() {
            return Err(failure(format!(
                "Value and AttributeValueList cannot be used together for Attribute: {name}"
            )));
        }
        let operands = match (value, list) {
            (Some(value), _) => vec![value],
            (_, Some(list)) => list
                .as_array()
                .ok_or_else(|| invalid("AttributeValueList must be a list"))?
                .iter()
                .collect(),
            _ if matches!(comparison, "NULL" | "NOT_NULL") => Vec::new(),
            _ => {
                return Err(failure(format!(
                    "Value or AttributeValueList must be used with ComparisonOperator: {comparison} for Attribute: {name}"
                )));
            }
        };
        let valid_count = match comparison {
            "NULL" | "NOT_NULL" => operands.is_empty(),
            "BETWEEN" => operands.len() == 2,
            "IN" => !operands.is_empty(),
            "EQ" | "NE" | "LT" | "LE" | "GT" | "GE" | "CONTAINS" | "NOT_CONTAINS"
            | "BEGINS_WITH" => operands.len() == 1,
            _ => return Err(failure("Invalid comparison operator".into())),
        };
        if !valid_count {
            return Err(failure(format!(
                "Invalid number of argument(s) for the {comparison} ComparisonOperator"
            )));
        }
        let mut operands = operands
            .into_iter()
            .map(literal)
            .collect::<Result<Vec<_>, _>>()?;
        if !matches!(comparison, "EQ" | "NE" | "NULL" | "NOT_NULL") {
            for operand in &operands {
                let Operand::Literal(value) = operand else {
                    unreachable!("literal")
                };
                if value.get("S").is_none()
                    && value.get("B").is_none()
                    && (value.get("N").is_none() || comparison == "BEGINS_WITH")
                {
                    return Err(invalid("Invalid legacy comparison operand type"));
                }
            }
        }
        let condition = match comparison {
            "EQ" => Condition::Compare(path, "=".into(), operands.remove(0)),
            // Legacy NE also matches missing attributes, unlike the expression <>.
            "NE" => Condition::Not(Box::new(Condition::Compare(
                path,
                "=".into(),
                operands.remove(0),
            ))),
            "LT" | "LE" | "GT" | "GE" => Condition::Compare(
                path,
                match comparison {
                    "LT" => "<",
                    "LE" => "<=",
                    "GT" => ">",
                    _ => ">=",
                }
                .into(),
                operands.remove(0),
            ),
            "NULL" | "NOT_NULL" => Condition::Function(
                if comparison == "NULL" {
                    "attribute_not_exists"
                } else {
                    "attribute_exists"
                }
                .into(),
                vec![path],
            ),
            "CONTAINS" => {
                Condition::Function("legacy_contains".into(), vec![path, operands.remove(0)])
            }
            "NOT_CONTAINS" => Condition::And(
                Box::new(Condition::Function(
                    "attribute_exists".into(),
                    vec![path.clone()],
                )),
                Box::new(Condition::Not(Box::new(Condition::Function(
                    "legacy_contains".into(),
                    vec![path, operands.remove(0)],
                )))),
            ),
            "BEGINS_WITH" => {
                Condition::Function("begins_with".into(), vec![path, operands.remove(0)])
            }
            "IN" => Condition::In(path, operands),
            "BETWEEN" => {
                let (Operand::Literal(low), Operand::Literal(high)) = (&operands[0], &operands[1])
                else {
                    unreachable!("literals")
                };
                if !expressions::compare(low, high).is_some_and(|order| order != Ordering::Greater)
                {
                    return Err(invalid(
                        "BETWEEN requires ordered operands of the same type",
                    ));
                }
                Condition::Between(path, operands.remove(0), operands.remove(0))
            }
            _ => unreachable!("validated operator"),
        };
        conditions.push(condition);
    }
    // Keep evaluation depth bounded even for large legacy condition maps.
    while conditions.len() > 1 {
        let mut next = Vec::new();
        let mut iter = conditions.into_iter();
        while let Some(left) = iter.next() {
            next.push(match iter.next() {
                Some(right) if operator == Some("OR") => {
                    Condition::Or(Box::new(left), Box::new(right))
                }
                Some(right) => Condition::And(Box::new(left), Box::new(right)),
                None => left,
            });
        }
        conditions = next;
    }
    Ok(conditions.pop())
}

fn literal(value: &Value) -> Result<Operand, Error> {
    let mut item = json!({"value": value});
    values::item(&mut item)?;
    Ok(Operand::Literal(item["value"].clone()))
}
