use super::*;

pub(super) fn name(value: &str) -> bool {
    static NAME: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();
    value.chars().count() <= 80
        && NAME
            .get_or_init(|| {
                regex::Regex::new(r"^\p{ID_Start}\p{ID_Continue}*$").expect("variable name pattern")
            })
            .is_match(value)
}

pub(super) fn validate(
    assign: &Value,
    jsonata: bool,
    result: bool,
    error: bool,
) -> Result<Vec<String>, Error> {
    let fields = assign
        .as_object()
        .ok_or_else(|| definition::bad("Assign must be an object"))?;
    let mut names = Vec::new();
    for key in fields.keys() {
        let key = if jsonata {
            key.as_str()
        } else {
            key.strip_suffix(".$").unwrap_or(key)
        };
        if key == "states" || !name(key) {
            return Err(definition::bad(format!("Invalid variable name {key}")));
        }
        names.push(key.to_owned());
    }
    if jsonata {
        jsonata::validate(assign, result, error)?;
    } else {
        data::validate_template(assign).map_err(|e| definition::bad(e.message))?;
    }
    Ok(names)
}

pub(super) fn visible(runtime: &Value) -> Value {
    if runtime.get("variables").is_none() && runtime.get("outerVariables").is_none() {
        return Value::Null;
    }
    let mut values = runtime["outerVariables"]
        .as_object()
        .cloned()
        .unwrap_or_default();
    if let Some(local) = runtime["variables"].as_object() {
        values.extend(local.clone());
    }
    Value::Object(values)
}

fn value_bytes(values: &Value) -> usize {
    values.as_object().map_or(0, |fields| {
        fields.values().map(|v| v.to_string().len()).sum()
    })
}

pub(super) fn children_bytes(runtime: &Value) -> usize {
    runtime["group"]["active"].as_array().map_or(0, |children| {
        children.iter().map(|child| bytes(&child["runtime"])).sum()
    })
}

pub(super) fn bytes(runtime: &Value) -> usize {
    value_bytes(&runtime["variables"]) + children_bytes(runtime)
}

pub(super) fn evaluate(
    assign: Option<&Value>,
    jsonata: bool,
    input: &Value,
    states: &Value,
    context: &Value,
    variables: &Value,
) -> Result<Value, Error> {
    let Some(assign) = assign else {
        return Ok(Value::Null);
    };
    let values = if jsonata {
        jsonata::evaluate(assign, states, variables)?
    } else {
        data::template(assign, input, context, variables)?
    };
    if value_bytes(&values) > 262144 {
        return Err(Error::new(
            "States.DataLimitExceeded",
            "Assign exceeds the 256 KiB variable limit",
        ));
    }
    Ok(values)
}

pub(super) fn commit(
    runtime: &mut Value,
    assigned: &Value,
    budget: &mut executions::Budget,
) -> Result<(), Error> {
    let Some(assigned) = assigned.as_object() else {
        return Ok(());
    };
    let before = value_bytes(&runtime["variables"]);
    let mut values = runtime["variables"]
        .as_object()
        .cloned()
        .unwrap_or_default();
    values.extend(assigned.clone());
    let values = Value::Object(values);
    let total = budget.variable_bytes - before + value_bytes(&values);
    if total > 10 * 1024 * 1024 {
        return Err(Error::new(
            "States.DataLimitExceeded",
            "Execution variables exceed 10 MiB",
        ));
    }
    budget.variable_bytes = total;
    runtime["variables"] = values;
    Ok(())
}
