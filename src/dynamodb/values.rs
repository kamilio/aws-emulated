use super::invalid;
use crate::Error;
use base64::{Engine, engine::general_purpose::STANDARD};
use bigdecimal::BigDecimal;
use serde_json::Value;
use std::{collections::BTreeSet, str::FromStr};

pub(super) fn number(value: &str) -> Result<String, Error> {
    if value.is_empty()
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || b"+-.eE".contains(&byte))
    {
        return Err(invalid("Invalid number"));
    }
    let number = BigDecimal::from_str(value)
        .map_err(|_| invalid("Invalid number"))?
        .normalized();
    let (coefficient, exponent) = number.as_bigint_and_exponent();
    let digits = coefficient.to_string();
    let digits = digits.trim_start_matches('-');
    if digits != "0"
        && (digits.len() > 38
            || !((digits.len() as i64)
                .checked_sub(exponent)
                .and_then(|value| value.checked_sub(1)))
            .is_some_and(|value| (-130..=125).contains(&value)))
    {
        return Err(invalid(
            "Numbers must have at most 38 significant digits and an exponent between -130 and 125",
        ));
    }
    Ok(number.to_string())
}

pub(super) fn item(value: &mut Value) -> Result<usize, Error> {
    let attributes = value
        .as_object_mut()
        .ok_or_else(|| invalid("Item must be an attribute map"))?;
    let mut size = 0;
    for (name, value) in attributes {
        if name.is_empty() || name.len() > 65535 {
            return Err(invalid("Invalid attribute name"));
        }
        size += name.len() + attribute(value, 0)?;
    }
    if size > 409600 {
        return Err(invalid("Item size exceeds 400 KiB"));
    }
    Ok(size)
}

pub(super) fn attribute(value: &mut Value, depth: usize) -> Result<usize, Error> {
    if depth > 32 {
        return Err(invalid("Document nesting exceeds 32 levels"));
    }
    let object = value
        .as_object_mut()
        .ok_or_else(|| invalid("AttributeValue must be an object"))?;
    if object.len() != 1 {
        return Err(invalid("An AttributeValue must contain exactly one type"));
    }
    let (kind, value) = object.iter_mut().next().expect("one type");
    match kind.as_str() {
        "S" => Ok(value
            .as_str()
            .ok_or_else(|| invalid("S must be a string"))?
            .len()),
        "N" => {
            let normalized = number(
                value
                    .as_str()
                    .ok_or_else(|| invalid("N must be a string"))?,
            )?;
            let digits = BigDecimal::from_str(&normalized)
                .expect("validated number")
                .as_bigint_and_exponent()
                .0
                .to_string();
            let size = digits.trim_start_matches('-').len().div_ceil(2) + 1;
            *value = Value::String(normalized);
            Ok(size)
        }
        "B" => {
            let bytes = STANDARD
                .decode(value.as_str().ok_or_else(|| invalid("B must be base64"))?)
                .map_err(|_| invalid("Invalid base64 binary value"))?;
            *value = Value::String(STANDARD.encode(&bytes));
            Ok(bytes.len())
        }
        "BOOL" if value.is_boolean() => Ok(1),
        "NULL" if value == true => Ok(1),
        "L" => {
            let values = value
                .as_array_mut()
                .ok_or_else(|| invalid("L must be an array"))?;
            let mut size = 3;
            for value in values {
                size += 1 + attribute(value, depth + 1)?;
            }
            Ok(size)
        }
        "M" => {
            let values = value
                .as_object_mut()
                .ok_or_else(|| invalid("M must be a map"))?;
            let mut size = 3;
            for (name, value) in values {
                if name.is_empty() || name.len() > 65535 {
                    return Err(invalid("Invalid map attribute name"));
                }
                size += name.len() + 1 + attribute(value, depth + 1)?;
            }
            Ok(size)
        }
        "SS" | "NS" | "BS" => {
            let values = value
                .as_array_mut()
                .filter(|values| !values.is_empty())
                .ok_or_else(|| invalid("Sets must be nonempty arrays"))?;
            let mut unique = BTreeSet::new();
            let mut size = 0;
            for value in values {
                let string = value
                    .as_str()
                    .ok_or_else(|| invalid("Set members must be strings"))?;
                let mut scalar = serde_json::json!({&kind[..1]:string});
                size += attribute(&mut scalar, depth)?;
                *value = scalar[&kind[..1]].clone();
                if !unique.insert(value.as_str().expect("string").to_owned()) {
                    return Err(invalid("Set members must be unique"));
                }
            }
            Ok(size)
        }
        _ => Err(invalid("Invalid AttributeValue type or value")),
    }
}

pub(super) fn key_attribute(value: &Value, kind: &str, maximum: usize) -> Result<(), Error> {
    let scalar = value[kind]
        .as_str()
        .filter(|value| !value.is_empty())
        .ok_or_else(|| invalid("Key attribute has an invalid type or is empty"))?;
    let size = if kind == "B" {
        STANDARD
            .decode(scalar)
            .map_err(|_| invalid("Invalid binary key"))?
            .len()
    } else {
        scalar.len()
    };
    if size == 0 || size > maximum {
        return Err(invalid("Key attribute exceeds its size limit"));
    }
    Ok(())
}
