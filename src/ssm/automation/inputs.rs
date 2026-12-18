use super::*;

fn bad(message: impl Into<String>) -> Error {
    Error::new("InvalidAutomationExecutionParametersException", message)
}

fn typed(def: &Value, values: &Value) -> Result<Value, Error> {
    let list = values
        .as_array()
        .filter(|v| v.iter().all(Value::is_string))
        .ok_or_else(|| bad("Parameters must contain lists of strings"))?;
    let kind = def["type"].as_str().unwrap_or("");
    if kind == "StringList" {
        return Ok(values.clone());
    }
    if list.len() != 1 {
        return Err(bad("Scalar parameters require exactly one value"));
    }
    let text = list[0].as_str().unwrap();
    let value = if kind == "String" {
        json!(text)
    } else {
        serde_json::from_str(text).map_err(|_| bad("Invalid parameter value"))?
    };
    check_type(kind, &value)?;
    Ok(value)
}

fn check_type(kind: &str, value: &Value) -> Result<(), Error> {
    let valid = match kind {
        "String" => value.is_string(),
        "StringList" => value
            .as_array()
            .is_some_and(|v| v.iter().all(Value::is_string)),
        "Boolean" => value.is_boolean(),
        "Integer" => value.as_i64().is_some(),
        "StringMap" => value
            .as_object()
            .is_some_and(|v| v.values().all(Value::is_string)),
        "MapList" => value.as_array().is_some_and(|v| {
            v.iter().all(|v| {
                v.as_object()
                    .is_some_and(|v| v.values().all(Value::is_string))
            })
        }),
        _ => false,
    };
    if valid {
        Ok(())
    } else {
        Err(bad(format!("Invalid {kind} value")))
    }
}

pub(in crate::ssm) fn prepare(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    unbound: Option<&str>,
) -> Result<Value, Error> {
    let name = required(input, "DocumentName")?;
    let mut query = json!({"Name":name,"DocumentFormat":"JSON"});
    if let Some(version) = input.get("DocumentVersion") {
        if !version.is_string() {
            return Err(Error::new(
                "InvalidDocumentVersion",
                "Version must be a string",
            ));
        }
        query["DocumentVersion"] = version.clone();
    }
    let document = crate::ssm::documents::handle(db, ctx, "GetDocument", &query)?;
    if document["DocumentType"] != "Automation" {
        return Err(Error::new(
            "InvalidDocument",
            "Automation requires an Automation document",
        ));
    }
    let book: Value = serde_json::from_str(required(&document, "Content")?)
        .map_err(|_| Error::new("InvalidDocumentContent", "Invalid runbook JSON"))?;
    let invalid_book = || {
        Error::new(
            "InvalidDocumentContent",
            "Expected schemaVersion 0.3 and nonempty mainSteps with unique names and actions",
        )
    };
    if book["schemaVersion"] != "0.3" {
        return Err(invalid_book());
    }
    let steps = book["mainSteps"]
        .as_array()
        .filter(|v| !v.is_empty())
        .ok_or_else(invalid_book)?;
    let mut names = BTreeSet::new();
    for step in steps {
        let name = step["name"]
            .as_str()
            .filter(|v| !v.is_empty())
            .ok_or_else(invalid_book)?;
        if !names.insert(name) || step["action"].as_str().is_none_or(str::is_empty) {
            return Err(invalid_book());
        }
    }
    let parameters = parameters(&book, input.get("Parameters"), unbound)?;
    let mut variables = json!({});
    if let Some(definitions) = book.get("variables") {
        for (name, def) in definitions
            .as_object()
            .ok_or_else(|| bad("Invalid variables"))?
        {
            let value = def
                .get("default")
                .ok_or_else(|| bad("Variable requires a default"))?;
            check_type(def["type"].as_str().unwrap_or(""), value)?;
            variables[name] = if def["type"] == "StringList" {
                value.clone()
            } else {
                json!([value
                    .as_str()
                    .map(str::to_owned)
                    .unwrap_or_else(|| value.to_string())])
            };
        }
    }
    Ok(
        json!({"DocumentName":name,"DocumentVersion":document["DocumentVersion"],"Parameters":parameters,"Variables":variables,"_Book":book}),
    )
}

pub(in crate::ssm) fn parameters(
    book: &Value,
    supplied: Option<&Value>,
    unbound: Option<&str>,
) -> Result<Value, Error> {
    let empty = serde_json::Map::new();
    let definitions = match book.get("parameters") {
        Some(v) => v
            .as_object()
            .ok_or_else(|| bad("Invalid parameter definitions"))?,
        None => &empty,
    };
    let supplied = match supplied {
        Some(v) => v
            .as_object()
            .ok_or_else(|| bad("Parameters must be an object"))?,
        None => &empty,
    };
    if supplied.keys().any(|k| !definitions.contains_key(k))
        || unbound.is_some_and(|k| !definitions.contains_key(k))
    {
        return Err(bad("Unknown parameter"));
    }
    let mut parameters = json!({});
    for (name, def) in definitions {
        // With zero matching resources there is no target value to type-check.
        if Some(name.as_str()) == unbound {
            continue;
        }
        let values = if let Some(value) = supplied.get(name) {
            value.clone()
        } else {
            let value = def
                .get("default")
                .ok_or_else(|| bad(format!("Missing parameter {name}")))?;
            check_type(def["type"].as_str().unwrap_or(""), value)?;
            if def["type"] == "StringList" {
                value.clone()
            } else {
                json!([value
                    .as_str()
                    .map(str::to_owned)
                    .unwrap_or_else(|| value.to_string())])
            }
        };
        let value = typed(def, &values)?;
        let items = if def["type"] == "StringList" {
            value.as_array().unwrap().clone()
        } else {
            vec![value]
        };
        for item in items {
            if let Some(allowed) = def.get("allowedValues") {
                if !allowed.as_array().is_some_and(|v| v.contains(&item)) {
                    return Err(bad(format!("Parameter {name} is not an allowed value")));
                }
            }
            if let Some(pattern) = def["allowedPattern"].as_str() {
                let regex = regex::Regex::new(&format!("\\A(?:{pattern})\\z"))
                    .map_err(|_| bad("Invalid allowedPattern"))?;
                if !item.as_str().is_some_and(|v| regex.is_match(v)) {
                    return Err(bad(format!(
                        "Parameter {name} does not match allowedPattern"
                    )));
                }
            }
        }
        parameters[name] = values;
    }
    Ok(parameters)
}

fn reference(run: &Value, name: &str) -> Result<Value, Error> {
    if let Some(value) = run["Parameters"].get(name) {
        return typed(&run["_Book"]["parameters"][name], value);
    }
    if let Some(name) = name.strip_prefix("variable:") {
        if let Some(value) = run["Variables"].get(name) {
            return typed(&run["_Book"]["variables"][name], value);
        }
    }
    let field = match name {
        "automation:EXECUTION_ID" => Some("AutomationExecutionId"),
        "automation:DOCUMENT_NAME" => Some("DocumentName"),
        "automation:DOCUMENT_VERSION" => Some("DocumentVersion"),
        "global:ACCOUNT_ID" => Some("_Account"),
        "global:REGION" => Some("_Region"),
        _ => None,
    };
    if let Some(field) = field {
        if let Some(value) = run.get(field) {
            return Ok(value.clone());
        }
    }
    if name == "system:DATE_TIME" {
        return Ok(json!(
            chrono::Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string()
        ));
    }
    if name == "system:DATE" {
        return Ok(json!(chrono::Utc::now().format("%Y-%m-%d").to_string()));
    }
    if let Some((step, output)) = name.split_once('.') {
        for execution in run["StepExecutions"].as_array().into_iter().flatten().rev() {
            if execution["StepName"] == step {
                if let Some(value) = execution["Outputs"].get(output) {
                    return Ok(if value.as_array().is_some_and(|v| v.len() == 1) {
                        value[0].clone()
                    } else {
                        value.clone()
                    });
                }
            }
        }
    }
    Err(bad(format!("Unresolved automation reference {name}")))
}

pub(super) fn resolve(run: &Value, template: &Value) -> Result<Value, Error> {
    match template {
        Value::Object(values) => values
            .iter()
            .map(|(key, value)| Ok((key.clone(), resolve(run, value)?)))
            .collect::<Result<serde_json::Map<_, _>, Error>>()
            .map(Value::Object),
        Value::Array(values) => values
            .iter()
            .map(|v| resolve(run, v))
            .collect::<Result<Vec<_>, _>>()
            .map(Value::Array),
        Value::String(value) => {
            let mut rest = value.as_str();
            let mut result = String::new();
            while let Some(start) = rest.find("{{") {
                let tail = &rest[start + 2..];
                let end = tail
                    .find("}}")
                    .ok_or_else(|| bad("Unclosed automation reference"))?;
                let resolved = reference(run, tail[..end].trim())?;
                if start == 0 && result.is_empty() && end + 2 == tail.len() {
                    return Ok(resolved);
                }
                result.push_str(&rest[..start]);
                result.push_str(
                    &resolved
                        .as_str()
                        .map(str::to_owned)
                        .unwrap_or_else(|| resolved.to_string()),
                );
                rest = &tail[end + 2..];
            }
            result.push_str(rest);
            Ok(json!(result))
        }
        _ => Ok(template.clone()),
    }
}
