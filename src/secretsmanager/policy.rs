use super::*;

pub(super) fn parse(document: &str) -> Result<Value, Error> {
    if document.trim().is_empty() || document.chars().count() > 20480 {
        return Err(invalid("ResourcePolicy must contain 1 to 20480 characters"));
    }
    let malformed = || {
        Error::new(
            "MalformedPolicyDocumentException",
            "ResourcePolicy must be a JSON policy document",
        )
    };
    let policy: Value = serde_json::from_str(document).map_err(|_| malformed())?;
    if !policy.is_object()
        || !(policy["Statement"].is_object()
            || policy["Statement"]
                .as_array()
                .is_some_and(|statements| statements.iter().all(Value::is_object)))
    {
        return Err(malformed());
    }
    Ok(policy)
}

fn wildcard(principal: &Value) -> bool {
    match principal {
        Value::String(value) => value == "*",
        Value::Array(values) => values.iter().any(wildcard),
        Value::Object(values) => values.values().any(wildcard),
        _ => false,
    }
}

pub(super) fn findings(policy: &Value) -> Vec<Value> {
    let statements = policy["Statement"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_else(|| std::slice::from_ref(&policy["Statement"]));
    statements.iter().filter(|statement| {
        statement["Effect"].as_str().is_some_and(|effect| effect.eq_ignore_ascii_case("Allow"))
            && (wildcard(&statement["Principal"])
                || (statement.get("NotPrincipal").is_some() && !wildcard(&statement["NotPrincipal"])))
    }).map(|_| json!({
        "CheckName":"REFLEXIVE_PRINCIPAL_CHECK",
        "ErrorMessage":"The resource policy grants broad access to the secret. Use specific principals instead of a wildcard or NotPrincipal grant."
    })).collect()
}
