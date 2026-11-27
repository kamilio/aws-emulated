use super::*;

pub(super) fn validate(
    request: &Request<'_>,
    method: &Value,
    snapshot: &Value,
) -> Result<(), Error> {
    let Some(id) = method["requestValidatorId"]
        .as_str()
        .filter(|v| !v.is_empty())
    else {
        return Ok(());
    };
    let validator = snapshot["requestValidators"]
        .as_array()
        .and_then(|v| v.iter().find(|v| v["id"] == id))
        .ok_or_else(|| {
            failure(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Request validator is unavailable",
            )
        })?;
    if validator["validateRequestParameters"] == true {
        let mut missing = Vec::new();
        for (expression, required) in method["requestParameters"]
            .as_object()
            .into_iter()
            .flatten()
        {
            if required != true {
                continue;
            }
            let Some((kind, name)) = expression
                .strip_prefix("method.request.")
                .and_then(|v| v.split_once('.'))
            else {
                continue;
            };
            let present = match kind {
                "header" => request
                    .headers
                    .get_all(name)
                    .iter()
                    .any(|v| !v.as_bytes().is_empty()),
                "querystring" => {
                    url::form_urlencoded::parse(request.uri.query().unwrap_or_default().as_bytes())
                        .any(|(k, v)| k == name && !v.is_empty())
                }
                "path" => request
                    .parameters
                    .get(name)
                    .is_some_and(|v| !v.0.is_empty()),
                _ => false,
            };
            if !present && !missing.contains(&name) {
                missing.push(name);
            }
        }
        if !missing.is_empty() {
            return Err(failure(
                StatusCode::BAD_REQUEST,
                &format!(
                    "Missing required request parameters: [{}]",
                    missing.join(", ")
                ),
            ));
        }
    }
    if validator["validateRequestBody"] != true {
        return Ok(());
    }
    let content = request
        .headers
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/json")
        .split(';')
        .next()
        .unwrap_or_default()
        .trim();
    let Some(name) = method["requestModels"]
        .get(content)
        .or_else(|| method["requestModels"].get("$default"))
        .and_then(Value::as_str)
    else {
        return Ok(());
    };
    let models = snapshot["models"].as_array().ok_or_else(gateway)?;
    let model = models
        .iter()
        .find(|v| v["name"] == name)
        .ok_or_else(gateway)?;
    let compiled = super::super::models::compile(request.aid, model, models).map_err(|_| {
        failure(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Request model is invalid",
        )
    })?;
    if let Some(compiled) = compiled {
        let body: Value = serde_json::from_slice(&request.body)
            .map_err(|_| failure(StatusCode::BAD_REQUEST, "Invalid request body"))?;
        if !compiled.is_valid(&body) {
            return Err(failure(StatusCode::BAD_REQUEST, "Invalid request body"));
        }
    }
    Ok(())
}
