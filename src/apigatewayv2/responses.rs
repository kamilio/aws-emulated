use super::*;

pub(super) fn dispatch(
    db: &Connection,
    ctx: &Context,
    method: &Method,
    uri: &Uri,
    path: &[String],
    input: &Value,
) -> Result<(StatusCode, Value), Error> {
    if !(6..=7).contains(&path.len()) {
        return Err(Error::unsupported(uri.path()));
    }
    let api = &path[2];
    let mut parent = resource(db, api, &path[3], &path[4])?;
    if path[3] == "routes" && path[5] == "requestparameters" {
        if path.len() != 7 || *method != Method::DELETE {
            return Err(Error::unsupported(uri.path()));
        }
        parent["requestParameters"]
            .as_object_mut()
            .and_then(|parameters| parameters.remove(&path[6]))
            .ok_or_else(missing)?;
        save(db, api, "routes", &path[4], &parent)?;
        return Ok((StatusCode::NO_CONTENT, json!({})));
    }
    let (key, identifier) = match (path[3].as_str(), path[5].as_str()) {
        ("integrations", "integrationresponses") => {
            ("integrationResponseKey", "integrationResponseId")
        }
        ("routes", "routeresponses") => ("routeResponseKey", "routeResponseId"),
        _ => return Err(Error::unsupported(uri.path())),
    };
    let kind = format!("{}/{}", path[5], path[4]);
    if path.len() == 6 {
        return match method.as_str() {
            "GET" => Ok((
                StatusCode::OK,
                control::page(ctx, uri, resources(db, api, &kind)?)?,
            )),
            "POST" => {
                validate(db, api, &kind, "", key, input)?;
                let id = id();
                let mut value = input.clone();
                value[identifier] = json!(id);
                save(db, api, &kind, &id, &value)?;
                Ok((StatusCode::CREATED, value))
            }
            _ => Err(Error::unsupported(method.as_str())),
        };
    }
    let id = &path[6];
    let mut value = resource(db, api, &kind, id)?;
    match method.as_str() {
        "GET" => Ok((StatusCode::OK, value)),
        "PATCH" => {
            value.as_object_mut().expect("response").remove(identifier);
            control::merge(&mut value, input);
            validate(db, api, &kind, id, key, &value)?;
            value[identifier] = json!(id);
            save(db, api, &kind, id, &value)?;
            Ok((StatusCode::OK, value))
        }
        "DELETE" => {
            db.execute(
                "DELETE FROM apigateway_resources WHERE api=?1 AND kind=?2 AND id=?3",
                params![api, kind, id],
            )?;
            Ok((StatusCode::NO_CONTENT, json!({})))
        }
        _ => Err(Error::unsupported(method.as_str())),
    }
}

fn validate(
    db: &Connection,
    api: &str,
    kind: &str,
    id: &str,
    key: &str,
    value: &Value,
) -> Result<(), Error> {
    let route = key == "routeResponseKey";
    let selection = required(value, key)?;
    if route && selection != "$default" {
        return Err(invalid("Route response key must be $default"));
    }
    for (field, value) in value.as_object().expect("response") {
        let valid = match field.as_str() {
            field if field == key => value.is_string(),
            "contentHandlingStrategy" if !route => matches!(
                value.as_str(),
                Some("CONVERT_TO_BINARY" | "CONVERT_TO_TEXT")
            ),
            "templateSelectionExpression" if !route => value.is_string(),
            "modelSelectionExpression" if route => value.is_string(),
            "responseTemplates" if !route => string_map(value),
            "responseModels" if route => string_map(value),
            "responseParameters" if !route => string_map(value),
            "responseParameters" => value.as_object().is_some_and(|parameters| {
                parameters.values().all(|parameter| {
                    parameter.as_object().is_some_and(|constraint| {
                        constraint
                            .iter()
                            .all(|(key, value)| key == "required" && value.is_boolean())
                    })
                })
            }),
            _ => false,
        };
        if !valid {
            return Err(invalid(format!("Invalid response field: {field}")));
        }
    }
    if resources(db, api, kind)?
        .iter()
        .any(|(other, value)| other != id && value[key] == selection)
    {
        return Err(conflict("Response key already exists"));
    }
    Ok(())
}

fn string_map(value: &Value) -> bool {
    value
        .as_object()
        .is_some_and(|map| map.values().all(Value::is_string))
}
