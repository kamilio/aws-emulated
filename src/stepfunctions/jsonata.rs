use super::*;

fn compile(value: &Value) -> Result<seuil::Seuil, Error> {
    let expression = value
        .as_str()
        .and_then(|v| v.strip_prefix("{%"))
        .and_then(|v| v.strip_suffix("%}"))
        .ok_or_else(|| {
            definition::bad("JSONata Condition must be a boolean or a {% expression %} string")
        })?;
    seuil::Seuil::compile(expression.trim())
        .map_err(|e| definition::bad(format!("Invalid JSONata Condition: {e}")))
}

pub(super) fn validate(choice: &Value) -> Result<(), Error> {
    let fields = choice
        .as_object()
        .ok_or_else(|| definition::bad("Choice rule must be an object"))?;
    if fields
        .keys()
        .any(|key| !matches!(key.as_str(), "Condition" | "Next" | "Comment"))
    {
        return Err(definition::bad(
            "JSONata Choice rules accept Condition, Next and Comment",
        ));
    }
    if !choice["Condition"].is_boolean() {
        compile(&choice["Condition"])?;
    }
    Ok(())
}

pub(super) fn matches(condition: &Value, input: &Value, context: &Value) -> Result<bool, Error> {
    if let Some(value) = condition.as_bool() {
        return Ok(value);
    }
    let expression = compile(condition)?;
    let mut bindings = serde_json::Map::new();
    bindings.insert("states".into(), json!({"input":input,"context":context}));
    let config = seuil::EvalConfig {
        max_depth: Some(128),
        time_limit_ms: Some(100),
        ..Default::default()
    };
    let result = expression
        .evaluate_with_config_and_bindings(&Value::Null, &config, Some(&bindings))
        .map_err(|e| Error::new("States.QueryEvaluationError", e.to_string()))?;
    result.as_bool().ok_or_else(|| {
        Error::new(
            "States.QueryEvaluationError",
            "JSONata Choice Condition must evaluate to a boolean",
        )
    })
}
