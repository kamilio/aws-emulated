use super::*;
use serde_json_path::JsonPath;
#[derive(Debug)]
pub(super) enum Part {
    Field(String),
    Index(usize),
}
fn runtime(message: impl Into<String>) -> Error {
    Error::new("States.Runtime", message)
}
pub(super) fn reference(path: &str) -> Result<Vec<Part>, Error> {
    JsonPath::parse(path).map_err(|e| runtime(e.to_string()))?;
    let mut rest = path
        .strip_prefix('$')
        .ok_or_else(|| runtime("JSONPath must start with $"))?;
    let mut parts = Vec::new();
    while !rest.is_empty() {
        if let Some(next) = rest.strip_prefix('.') {
            let end = next.find(['.', '[']).unwrap_or(next.len());
            let field = &next[..end];
            if field.is_empty() || field.chars().any(|c| "*?@:(),]".contains(c)) {
                return Err(runtime("Expected a JSON reference path"));
            }
            parts.push(Part::Field(field.into()));
            rest = &next[end..];
        } else if let Some(next) = rest.strip_prefix('[') {
            if next.starts_with(['\'', '"']) {
                let quote = next.as_bytes()[0];
                let mut escaped = false;
                let mut end = None;
                for (i, b) in next.bytes().enumerate().skip(1) {
                    if escaped {
                        escaped = false;
                    } else if b == b'\\' {
                        escaped = true;
                    } else if b == quote {
                        end = Some(i);
                        break;
                    }
                }
                let end = end.ok_or_else(|| runtime("Unclosed JSONPath field"))?;
                let token = &next[..=end];
                let field = if quote == b'"' {
                    serde_json::from_str::<String>(token)
                        .map_err(|_| runtime("Invalid quoted path"))?
                } else {
                    token[1..token.len() - 1]
                        .replace("\\'", "'")
                        .replace("\\\\", "\\")
                };
                rest = next[end + 1..]
                    .strip_prefix(']')
                    .ok_or_else(|| runtime("Unclosed JSONPath field"))?;
                parts.push(Part::Field(field));
            } else {
                let (index, next) = next
                    .split_once(']')
                    .ok_or_else(|| runtime("Unclosed JSONPath index"))?;
                if index.is_empty() || !index.bytes().all(|b| b.is_ascii_digit()) {
                    return Err(runtime("Expected a JSON reference path"));
                }
                parts.push(Part::Index(
                    index
                        .parse()
                        .map_err(|_| runtime("Invalid JSONPath index"))?,
                ));
                rest = next;
            }
        } else {
            return Err(runtime("Invalid JSON reference path"));
        }
    }
    Ok(parts)
}
fn variable(path: &str) -> Option<(&str, &str)> {
    let rest = path.strip_prefix('$')?;
    if rest.is_empty() || rest.starts_with(['$', '.', '[']) { return None; }
    let end = rest.find(['.', '[']).unwrap_or(rest.len());
    Some((&rest[..end], &rest[end..]))
}
pub(super) fn validate_reference(path: &str) -> Result<(), Error> {
    if let Some((name, rest)) = variable(path) {
        if !variables::name(name) { return Err(runtime("Invalid variable name")); }
        return reference(&format!("${rest}")).map(|_| ());
    }
    reference(path.strip_prefix('$').filter(|v| v.starts_with('$')).unwrap_or(path)).map(|_| ())
}
pub(super) fn validate_path(path: &str) -> Result<(), Error> {
    if let Some((name, rest)) = variable(path) {
        if !variables::name(name) { return Err(runtime("Invalid variable name")); }
        return validate_path(&format!("${rest}"));
    }
    JsonPath::parse(if path.starts_with("$$") {
        &path[1..]
    } else {
        path
    })
    .map(|_| ())
    .map_err(|e| runtime(format!("Invalid JSONPath: {e}")))
}
pub(super) fn select(path: &str, input: &Value, context: &Value, variables: &Value) -> Result<Value, Error> {
    if let Some((name, rest)) = variable(path) {
        let value = variables.get(name).ok_or_else(|| runtime(format!("Variable ${name} has no value")))?;
        return select(&format!("${rest}"), value, context, variables);
    }
    let (path, input) = if path.starts_with("$$") {
        (&path[1..], context)
    } else {
        (path, input)
    };
    if let Ok(parts) = reference(path) {
        let mut value = input;
        for part in parts {
            value = match part {
                Part::Field(key) => value.get(key.as_str()),
                Part::Index(index) => value.get(index),
            }
            .ok_or_else(|| runtime(format!("Path {path} does not exist")))?;
        }
        return Ok(value.clone());
    }
    let path = JsonPath::parse(path).map_err(|e| runtime(e.to_string()))?;
    Ok(json!(path.query(input).all()))
}
pub(super) fn filter(
    value: Option<&Value>,
    input: &Value,
    context: &Value,
    variables: &Value,
) -> Result<Value, Error> {
    match value {
        None => Ok(input.clone()),
        Some(Value::Null) => Ok(json!({})),
        Some(v) => select(
            v.as_str()
                .ok_or_else(|| runtime("Path must be a string or null"))?,
            input,
            context,
            variables,
        ),
    }
}
pub(super) fn merge(path: Option<&Value>, input: &Value, result: Value) -> Result<Value, Error> {
    let path = match path {
        None => "$",
        Some(Value::Null) => return Ok(input.clone()),
        Some(v) => v.as_str().ok_or_else(|| runtime("Invalid ResultPath"))?,
    };
    let parts = reference(path)?;
    let mut output = input.clone();
    let mut current = &mut output;
    for (i, part) in parts.iter().enumerate() {
        let last = i + 1 == parts.len();
        current = match part {
            Part::Field(key) => {
                let map = current.as_object_mut().ok_or_else(|| {
                    Error::new(
                        "States.ReferencePathConflict",
                        "Cannot write a child field into a scalar or array",
                    )
                })?;
                map.entry(key.clone())
                    .or_insert_with(|| if last { Value::Null } else { json!({}) })
            }
            Part::Index(index) => current
                .as_array_mut()
                .and_then(|v| v.get_mut(*index))
                .ok_or_else(|| {
                    Error::new(
                        "States.ReferencePathConflict",
                        "ResultPath array index does not exist",
                    )
                })?,
        };
    }
    *current = result;
    Ok(output)
}
enum Expr {
    Path(String),
    Literal(Value),
    Call(String, Vec<Expr>),
}
pub(super) fn json_to_string_input(parameters: &Value) -> bool {
    parameters["Input.$"].as_str().is_some_and(
        |source| matches!(expression(source, 0), Ok(Expr::Call(name, _)) if name == "JsonToString"),
    )
}
fn expression(source: &str, depth: usize) -> Result<Expr, Error> {
    if depth > 10 {
        return Err(runtime("At most ten nested intrinsic functions"));
    }
    let source = source.trim();
    if source.starts_with('$') {
        validate_path(source)?;
        return Ok(Expr::Path(source.into()));
    }
    if let Some(call) = source.strip_prefix("States.") {
        let (name, args) = call
            .split_once('(')
            .ok_or_else(|| runtime("Invalid intrinsic call"))?;
        let args = args
            .strip_suffix(')')
            .ok_or_else(|| runtime("Invalid intrinsic call"))?;
        if !matches!(
            name,
            "Array"
                | "ArrayLength"
                | "ArrayGetItem"
                | "ArrayContains"
                | "JsonToString"
                | "StringToJson"
                | "Format"
                | "UUID"
                | "Base64Encode"
                | "Base64Decode"
                | "MathAdd"
        ) {
            return Err(Error::unsupported(&format!("States.{name}")));
        }
        let mut fields = Vec::new();
        let mut start = 0;
        let mut nesting = 0;
        let mut quote = false;
        let mut escaped = false;
        for (i, c) in args.char_indices() {
            if escaped {
                escaped = false;
                continue;
            }
            if c == '\\' {
                escaped = true;
                continue;
            }
            if c == '\'' {
                quote = !quote;
                continue;
            }
            if !quote {
                match c {
                    '(' => nesting += 1,
                    ')' => {
                        nesting -= 1;
                        if nesting < 0 {
                            return Err(runtime("Unbalanced intrinsic call"));
                        }
                    }
                    ',' if nesting == 0 => {
                        fields.push(expression(&args[start..i], depth + 1)?);
                        start = i + 1;
                    }
                    _ => {}
                }
            }
        }
        if quote || nesting != 0 || escaped {
            return Err(runtime("Unclosed intrinsic argument"));
        }
        if !args.is_empty() {
            fields.push(expression(&args[start..], depth + 1)?);
        }
        let valid = match name {
            "UUID" => fields.is_empty(),
            "Array" => true,
            "Format" => !fields.is_empty(),
            "ArrayGetItem" | "ArrayContains" | "MathAdd" => fields.len() == 2,
            _ => fields.len() == 1,
        };
        if !valid {
            return Err(runtime("Wrong intrinsic argument count"));
        }
        return Ok(Expr::Call(name.into(), fields));
    }
    if let Some(value) = source.strip_prefix('\'').and_then(|v| v.strip_suffix('\'')) {
        let mut escaped = false;
        for character in value.chars() {
            if escaped {
                escaped = false;
            } else if character == '\\' {
                escaped = true;
            } else if character == '\'' {
                return Err(runtime("Unescaped quote in intrinsic string literal"));
            }
        }
        if escaped {
            return Err(runtime("Unclosed intrinsic escape"));
        }
        return Ok(Expr::Literal(json!(
            value.replace("\\'", "'").replace("\\\\", "\\")
        )));
    }
    serde_json::from_str(source)
        .map(Expr::Literal)
        .map_err(|_| runtime("Invalid intrinsic argument"))
}
fn evaluate(expr: Expr, input: &Value, context: &Value, variables: &Value) -> Result<Value, Error> {
    match expr {
        Expr::Literal(v) => Ok(v),
        Expr::Path(path) => select(&path, input, context, variables),
        Expr::Call(name, args) => {
            let args = args
                .into_iter()
                .map(|v| evaluate(v, input, context, variables))
                .collect::<Result<Vec<_>, _>>()?;
            let bad = || runtime(format!("Invalid States.{name} arguments"));
            Ok(match name.as_str() {
                "Array" => json!(args),
                "UUID" => json!(uuid::Uuid::new_v4().to_string()),
                "JsonToString" => json!(args[0].to_string()),
                "StringToJson" => {
                    serde_json::from_str(args[0].as_str().ok_or_else(bad)?).map_err(|_| bad())?
                }
                "ArrayLength" => json!(args[0].as_array().ok_or_else(bad)?.len()),
                "ArrayGetItem" => args[0]
                    .as_array()
                    .and_then(|v| v.get(args[1].as_u64()? as usize))
                    .ok_or_else(bad)?
                    .clone(),
                "ArrayContains" => json!(args[0].as_array().ok_or_else(bad)?.contains(&args[1])),
                "Base64Encode" => json!(
                    base64::engine::general_purpose::STANDARD
                        .encode(args[0].as_str().ok_or_else(bad)?)
                ),
                "Base64Decode" => json!(
                    String::from_utf8(
                        base64::engine::general_purpose::STANDARD
                            .decode(args[0].as_str().ok_or_else(bad)?)
                            .map_err(|_| bad())?
                    )
                    .map_err(|_| bad())?
                ),
                "MathAdd" => {
                    let a = args[0].as_f64().ok_or_else(bad)?.round();
                    let b = args[1].as_f64().ok_or_else(bad)?.round();
                    let sum = a + b;
                    if a < i32::MIN as f64
                        || a > i32::MAX as f64
                        || b < i32::MIN as f64
                        || b > i32::MAX as f64
                        || sum < i32::MIN as f64
                        || sum > i32::MAX as f64
                    {
                        return Err(bad());
                    }
                    json!(sum as i32)
                }
                "Format" => {
                    let format = args[0].as_str().ok_or_else(bad)?;
                    let mut result = String::new();
                    let mut args = args[1..].iter();
                    let mut chars = format.chars();
                    while let Some(c) = chars.next() {
                        match c {
                            '\\' => result.push(chars.next().ok_or_else(bad)?),
                            '{' => {
                                if chars.next() != Some('}') {
                                    return Err(bad());
                                }
                                let value = args.next().ok_or_else(bad)?;
                                result.push_str(
                                    &value
                                        .as_str()
                                        .map(str::to_owned)
                                        .unwrap_or_else(|| value.to_string()),
                                );
                            }
                            '}' => return Err(bad()),
                            _ => result.push(c),
                        }
                    }
                    if args.next().is_some() {
                        return Err(bad());
                    }
                    json!(result)
                }
                _ => unreachable!("validated intrinsic"),
            })
        }
    }
}
pub(super) fn validate_template(value: &Value) -> Result<(), Error> {
    match value {
        Value::Object(map) => {
            for (key, value) in map {
                if let Some(field) = key.strip_suffix(".$") {
                    if map.contains_key(field) {
                        return Err(runtime("Duplicate parameter key"));
                    }
                    let source = value
                        .as_str()
                        .ok_or_else(|| runtime("Dynamic parameters must be strings"))?;
                    if !source.starts_with('$') && !source.starts_with("States.") {
                        return Err(runtime("Dynamic parameters require a path or intrinsic"));
                    }
                    expression(source, 0)?;
                } else {
                    validate_template(value)?;
                }
            }
        }
        Value::Array(values) => {
            for v in values {
                validate_template(v)?;
            }
        }
        _ => {}
    }
    Ok(())
}
pub(super) fn template(value: &Value, input: &Value, context: &Value, variables: &Value) -> Result<Value, Error> {
    match value {
        Value::Object(map) => {
            let mut result = serde_json::Map::new();
            for (key, value) in map {
                if let Some(key) = key.strip_suffix(".$") {
                    result.insert(
                        key.into(),
                        evaluate(
                            expression(
                                value.as_str().ok_or_else(|| runtime("Invalid parameter"))?,
                                0,
                            )?,
                            input,
                            context,
                            variables,
                        )?,
                    );
                } else {
                    result.insert(key.clone(), template(value, input, context, variables)?);
                }
            }
            Ok(Value::Object(result))
        }
        Value::Array(values) => Ok(Value::Array(
            values
                .iter()
                .map(|v| template(v, input, context, variables))
                .collect::<Result<_, _>>()?,
        )),
        _ => Ok(value.clone()),
    }
}
