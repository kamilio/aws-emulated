use super::*;
use seuil::{
    evaluator::{engine::Evaluator, value::Value as JsonataValue},
    parser::ast::{Ast, AstKind, BinaryOp, UnaryOp},
};

pub(super) fn expression(value: &Value) -> bool {
    value.as_str().is_some_and(|v| v.starts_with("{%"))
}

fn compile(value: &Value) -> Result<Ast, Error> {
    let expression = value
        .as_str()
        .and_then(|v| v.strip_prefix("{%"))
        .and_then(|v| v.strip_suffix("%}"))
        .ok_or_else(|| {
            definition::bad("JSONata expressions must use {% expression %} delimiters")
        })?;
    seuil::parser::parse(expression.trim())
        .map_err(|e| definition::bad(format!("Invalid JSONata expression: {e}")))
}

// Walk the library's parsed expression, so quoted strings and contextual
// predicates are not mistaken for forbidden references to an input document.
fn references(ast: &Ast, implicit: bool, result: bool, error: bool) -> Result<(), Error> {
    let visit = |node: &Ast| references(node, implicit, result, error);
    let contextual = |node: &Ast| references(node, false, result, error);
    match &ast.kind {
        AstKind::Var(name) if name == "$" || name.is_empty() && implicit => {
            return Err(definition::bad(
                "ASL JSONata must use state variables instead of an implicit input document",
            ));
        }
        AstKind::Name(_) | AstKind::Wildcard | AstKind::Descendent | AstKind::Parent
            if implicit =>
        {
            return Err(definition::bad(
                "ASL JSONata does not provide an implicit input document",
            ));
        }
        AstKind::Path(nodes) => {
            if let Some(Ast {
                kind: AstKind::Var(name),
                ..
            }) = nodes.first()
                && name == "states"
                && let Some(Ast {
                    kind: AstKind::Name(field) | AstKind::String(field),
                    ..
                }) = nodes.get(1)
                && (field == "result" && !result || field == "errorOutput" && !error)
            {
                return Err(definition::bad(format!(
                    "$states.{field} is not available in this field"
                )));
            }
            for (i, node) in nodes.iter().enumerate() {
                if i == 0 {
                    visit(node)?;
                } else {
                    contextual(node)?;
                }
            }
        }
        AstKind::Unary(UnaryOp::Minus(node)) => visit(node)?,
        AstKind::Unary(UnaryOp::ArrayConstructor(nodes)) | AstKind::Block(nodes) => {
            for node in nodes {
                visit(node)?;
            }
        }
        AstKind::Unary(UnaryOp::ObjectConstructor(fields)) => {
            for (key, value) in fields {
                visit(key)?;
                visit(value)?;
            }
        }
        AstKind::Binary(op, left, right) => {
            visit(left)?;
            if matches!(op, BinaryOp::Map | BinaryOp::Predicate) {
                contextual(right)?;
            } else {
                visit(right)?;
            }
        }
        AstKind::GroupBy(node, fields) => {
            visit(node)?;
            for (key, value) in fields {
                contextual(key)?;
                contextual(value)?;
            }
        }
        AstKind::OrderBy(node, terms) => {
            visit(node)?;
            for (term, _) in terms {
                contextual(term)?;
            }
        }
        AstKind::Sort(terms) => {
            for (term, _) in terms {
                contextual(term)?;
            }
        }
        AstKind::Function { proc, args, .. } => {
            visit(proc)?;
            for arg in args {
                visit(arg)?;
            }
        }
        AstKind::Lambda { body, .. } => visit(body)?,
        AstKind::Ternary {
            cond,
            truthy,
            falsy,
        } => {
            visit(cond)?;
            visit(truthy)?;
            if let Some(node) = falsy {
                visit(node)?;
            }
        }
        AstKind::Transform {
            pattern,
            update,
            delete,
        } => {
            visit(pattern)?;
            contextual(update)?;
            if let Some(node) = delete {
                contextual(node)?;
            }
        }
        AstKind::Filter(node) => contextual(node)?,
        _ => {}
    }
    for node in ast
        .predicates
        .iter()
        .flatten()
        .chain(ast.stages.iter().flatten())
    {
        contextual(node)?;
    }
    if let Some((_, fields)) = &ast.group_by {
        for (key, value) in fields {
            contextual(key)?;
            contextual(value)?;
        }
    }
    Ok(())
}

pub(super) fn validate(value: &Value, result: bool, error: bool) -> Result<(), Error> {
    match value {
        Value::String(_) if expression(value) => {
            references(&compile(value)?, true, result, error)?;
        }
        Value::Array(values) => {
            for value in values {
                validate(value, result, error)?;
            }
        }
        Value::Object(values) => {
            for value in values.values() {
                validate(value, result, error)?;
            }
        }
        _ => {}
    }
    Ok(())
}

pub(super) fn validate_choice(choice: &Value) -> Result<(), Error> {
    let fields = choice
        .as_object()
        .ok_or_else(|| definition::bad("Choice rule must be an object"))?;
    if fields.keys().any(|key| {
        !matches!(
            key.as_str(),
            "Condition" | "Next" | "Comment" | "Assign" | "Output"
        )
    }) {
        return Err(definition::bad("Unsupported JSONata Choice rule field"));
    }
    if !choice["Condition"].is_boolean() {
        references(&compile(&choice["Condition"])?, true, false, false)?;
    }
    Ok(())
}

pub(super) fn error(message: impl Into<String>) -> Error {
    Error::new("States.QueryEvaluationError", message)
}

// Seuil's convenience API converts undefined and functions to null. ASL must
// distinguish those failures from a JSON null, including in nested results.
fn json(value: &JsonataValue<'_>) -> Result<Value, Error> {
    Ok(match value {
        JsonataValue::Null => Value::Null,
        JsonataValue::Bool(value) => json!(value),
        JsonataValue::Number(value)
            if value.fract() == 0.0 && *value >= 0.0 && *value < u64::MAX as f64 =>
        {
            json!(*value as u64)
        }
        JsonataValue::Number(value)
            if value.fract() == 0.0 && *value >= i64::MIN as f64 && *value < 0.0 =>
        {
            json!(*value as i64)
        }
        JsonataValue::Number(value) => serde_json::Number::from_f64(*value)
            .map(Value::Number)
            .ok_or_else(|| error("JSONata returned a non-finite number"))?,
        JsonataValue::String(value) => json!(value.as_str()),
        JsonataValue::Array(values, _) => {
            Value::Array(values.iter().map(|v| json(v)).collect::<Result<_, _>>()?)
        }
        JsonataValue::Object(values) => Value::Object(
            values
                .iter()
                .map(|(k, v)| Ok((k.clone(), json(v)?)))
                .collect::<Result<_, Error>>()?,
        ),
        JsonataValue::Range(values) => {
            if values.end().saturating_sub(values.start()) > 262144 {
                return Err(error("JSONata result exceeds the execution data limit"));
            }
            json!((values.start()..=values.end()).collect::<Vec<_>>())
        }
        _ => return Err(error("JSONata expression did not return a JSON value")),
    })
}

pub(super) fn evaluate(value: &Value, states: &Value, variables: &Value) -> Result<Value, Error> {
    match value {
        Value::String(_) if expression(value) => {
            let ast = compile(value)?;
            let arena = bumpalo::Bump::new();
            let environment = seuil::clock::RealEnvironment::default();
            let evaluator = Evaluator::new(&arena, &environment, None, 128, Some(100));
            evaluator.bind_natives();
            if let Some(variables) = variables.as_object() {
                for (name, value) in variables {
                    evaluator.bind(name, JsonataValue::from_json(&arena, value));
                }
            }
            evaluator.bind("states", JsonataValue::from_json(&arena, states));
            let result = evaluator
                .evaluate(&ast, JsonataValue::undefined(&arena))
                .map_err(|e| error(e.to_string()))?;
            json(result)
        }
        Value::Array(values) => Ok(Value::Array(
            values
                .iter()
                .map(|v| evaluate(v, states, variables))
                .collect::<Result<_, _>>()?,
        )),
        Value::Object(values) => Ok(Value::Object(
            values
                .iter()
                .map(|(k, v)| Ok((k.clone(), evaluate(v, states, variables)?)))
                .collect::<Result<_, Error>>()?,
        )),
        _ => Ok(value.clone()),
    }
}

pub(super) fn matches(
    condition: &Value,
    input: &Value,
    context: &Value,
    variables: &Value,
) -> Result<bool, Error> {
    evaluate(
        condition,
        &json!({"input":input,"context":context}),
        variables,
    )?
    .as_bool()
    .ok_or_else(|| error("JSONata Choice Condition must evaluate to a boolean"))
}
