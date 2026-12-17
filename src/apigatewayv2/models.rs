use super::*;

pub(super) fn dispatch(
    db: &Connection,
    ctx: &Context,
    method: &Method,
    uri: &Uri,
    path: &[String],
    input: &Value,
) -> Result<(StatusCode, Value), Error> {
    let api = &path[2];
    if path.len() == 4 {
        return match method.as_str() {
            "GET" => Ok((StatusCode::OK, control::page(ctx, uri, resources(db, api, "models")?)?)),
            "POST" => {
                let mut value = input.clone();
                validate(db, api, "", &value)?;
                let id = id();
                value["modelId"] = json!(id);
                save(db, api, "models", &id, &value)?;
                Ok((StatusCode::CREATED, value))
            }
            _ => Err(Error::unsupported(method.as_str())),
        };
    }
    if path.len() != 5 && !(path.len() == 6 && path[5] == "template" && *method == Method::GET) {
        return Err(Error::unsupported(uri.path()));
    }
    let id = &path[4];
    let mut value = resource(db, api, "models", id)?;
    if path.len() == 6 {
        return Ok((StatusCode::OK, json!({"value":value["schema"]})));
    }
    match method.as_str() {
        "GET" => Ok((StatusCode::OK, value)),
        "PATCH" => {
            value.as_object_mut().expect("model").remove("modelId");
            control::merge(&mut value, input);
            validate(db, api, id, &value)?;
            value["modelId"] = json!(id);
            save(db, api, "models", id, &value)?;
            Ok((StatusCode::OK, value))
        }
        "DELETE" => {
            db.execute("DELETE FROM apigateway_resources WHERE api=?1 AND kind='models' AND id=?2", params![api,id])?;
            Ok((StatusCode::NO_CONTENT, json!({})))
        }
        _ => Err(Error::unsupported(method.as_str())),
    }
}

fn validate(db: &Connection, api: &str, id: &str, value: &Value) -> Result<(), Error> {
    for (key, value) in value.as_object().expect("model") {
        if !matches!(key.as_str(), "name" | "schema" | "description" | "contentType") {
            return Err(invalid(format!("Unknown model field: {key}")));
        }
        if !value.is_string() {
            return Err(invalid(format!("{key} must be a string")));
        }
    }
    let name = required(value, "name")?;
    if name.len() > 128 || !name.bytes().all(|c| c.is_ascii_alphanumeric()) {
        return Err(invalid("Model name must be alphanumeric and at most 128 characters"));
    }
    let schema = required(value, "schema")?;
    if !serde_json::from_str::<Value>(schema).is_ok_and(|v| v.is_object()) {
        return Err(invalid("Model schema must be a JSON object"));
    }
    if resources(db, api, "models")?.iter().any(|(other, v)| other != id && v["name"] == name) {
        return Err(conflict("Model name already exists"));
    }
    Ok(())
}
