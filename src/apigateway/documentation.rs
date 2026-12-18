use super::*;

fn location(value: &Value) -> Result<Value, Error> {
    let kind = required(value, "type")?;
    let (path, method, status, name) = match kind {
        "API" => (false, false, false, false),
        "AUTHORIZER" | "MODEL" => (false, false, false, true),
        "RESOURCE" => (true, false, false, false),
        "METHOD" => (true, true, false, false),
        "PATH_PARAMETER" | "QUERY_PARAMETER" | "REQUEST_HEADER" | "REQUEST_BODY" => {
            (true, true, false, true)
        }
        "RESPONSE" | "RESPONSE_BODY" => (true, true, true, false),
        "RESPONSE_HEADER" => (true, true, true, true),
        _ => return Err(invalid("Invalid documentation location type")),
    };
    let mut result = json!({"type":kind});
    for (key, allowed, default) in [
        ("path", path, "/"),
        ("method", method, "*"),
        ("statusCode", status, "*"),
        ("name", name, ""),
    ] {
        if !allowed {
            if value.get(key).is_some() {
                return Err(invalid(format!("{key} is invalid for {kind}")));
            }
            continue;
        }
        let text = value.get(key).map_or(Ok(default), |v| {
            v.as_str().ok_or_else(|| invalid(format!("Invalid {key}")))
        })?;
        match key {
            "path" if !text.starts_with('/') || text.chars().any(char::is_whitespace) => {
                return Err(invalid("Invalid documentation path"));
            }
            "method" if text != "*" => validation::verb(text)?,
            "statusCode"
                if text != "*"
                    && !(text.len() == 3
                        && text.bytes().all(|v| v.is_ascii_digit())
                        && matches!(text.as_bytes()[0], b'1'..=b'5')) =>
            {
                return Err(invalid("Invalid documentation status code"));
            }
            "name" if text.is_empty() => {
                return Err(invalid("Documentation location name is required"));
            }
            _ => {}
        }
        result[key] = json!(text);
    }
    Ok(result)
}

fn properties(value: &Value) -> Result<Value, Error> {
    let text = value
        .as_str()
        .ok_or_else(|| invalid("Documentation properties must be a JSON object string"))?;
    let parsed: Value =
        serde_json::from_str(text).map_err(|_| invalid("Invalid documentation properties JSON"))?;
    if !parsed.is_object() {
        return Err(invalid(
            "Documentation properties must contain a JSON object",
        ));
    }
    Ok(parsed)
}

pub(super) fn import(
    db: &Connection,
    aid: &str,
    input: &Value,
    overwrite: bool,
    fail: bool,
) -> Result<Value, Error> {
    let definition = input
        .get("x-amazon-apigateway-documentation")
        .unwrap_or(input);
    let entries = definition["documentationParts"]
        .as_array()
        .ok_or_else(|| invalid("documentationParts must be an array"))?;
    let mut values = std::collections::HashMap::new();
    if overwrite {
        db.execute(
            "DELETE FROM rest_gateway_resources WHERE api=?1 AND kind='documentationparts'",
            [aid],
        )?;
    } else {
        for value in resources(db, aid, "documentationparts")? {
            values.insert(value["location"].clone(), value);
        }
    }
    let mut changed = std::collections::HashSet::new();
    let mut ids = Vec::new();
    let mut warnings = Vec::new();
    for entry in entries {
        let target = location(&entry["location"])?;
        let incoming = if entry["properties"].is_object() {
            entry["properties"].clone()
        } else {
            properties(&entry["properties"])?
        };
        if entry.as_object().is_some_and(|v| {
            v.keys()
                .any(|k| !matches!(k.as_str(), "location" | "properties"))
        }) {
            warnings.push("Ignored unknown documentation part fields");
        }
        let part = values
            .entry(target.clone())
            .or_insert_with(|| json!({"id":id(),"location":target,"properties":"{}"}));
        let mut merged = properties(&part["properties"])?;
        merged
            .as_object_mut()
            .expect("properties")
            .extend(incoming.as_object().expect("properties").clone());
        part["properties"] = json!(merged.to_string());
        if changed.insert(target) {
            ids.push(part["id"].clone());
        }
    }
    if fail && !warnings.is_empty() {
        return Err(invalid(warnings.join("; ")));
    }
    for target in changed {
        let value = &values[&target];
        save(db, aid, "documentationparts", required(value, "id")?, value)?;
    }
    let mut result = json!({"ids":ids});
    if !warnings.is_empty() {
        result["warnings"] = json!(warnings);
    }
    Ok(result)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn parts(
    db: &Connection,
    ctx: &Context,
    aid: &str,
    method: &Method,
    uri: &Uri,
    p: &[&str],
    input: &Value,
) -> Result<(StatusCode, Value), Error> {
    if p.len() == 4 {
        return match *method {
            Method::GET => {
                let query = url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
                    .collect::<std::collections::BTreeMap<_, _>>();
                if let Some(kind) = query.get("type") {
                    // Validate the enum without imposing location-specific required fields.
                    if !matches!(
                        kind.as_ref(),
                        "API"
                            | "AUTHORIZER"
                            | "MODEL"
                            | "RESOURCE"
                            | "METHOD"
                            | "PATH_PARAMETER"
                            | "QUERY_PARAMETER"
                            | "REQUEST_HEADER"
                            | "REQUEST_BODY"
                            | "RESPONSE"
                            | "RESPONSE_HEADER"
                            | "RESPONSE_BODY"
                    ) {
                        return Err(invalid("Invalid documentation location type"));
                    }
                }
                let status = query.get("locationStatus").map(|v| v.as_ref());
                if status.is_some_and(|v| !matches!(v, "DOCUMENTED" | "UNDOCUMENTED")) {
                    return Err(invalid("Invalid documentation location status"));
                }
                let values = resources(db, aid, "documentationparts")?
                    .into_iter()
                    .filter(|v| {
                        query
                            .get("type")
                            .is_none_or(|t| v["location"]["type"] == t.as_ref())
                            && query.get("path").is_none_or(|t| {
                                v["location"]["path"]
                                    .as_str()
                                    .is_some_and(|p| p.starts_with(t.as_ref()))
                            })
                            && query.get("name").is_none_or(|t| {
                                v["location"]["name"]
                                    .as_str()
                                    .is_some_and(|n| n.contains(t.as_ref()))
                            })
                            && status.is_none_or(|s| {
                                let documented = properties(&v["properties"])
                                    .is_ok_and(|p| p.as_object().is_some_and(|p| !p.is_empty()));
                                documented == (s == "DOCUMENTED")
                            })
                    })
                    .collect();
                Ok((StatusCode::OK, page(ctx, uri, values)?))
            }
            Method::POST => {
                let target = location(&input["location"])?;
                properties(&input["properties"])?;
                if resources(db, aid, "documentationparts")?
                    .iter()
                    .any(|v| v["location"] == target)
                {
                    return Err(conflict("Documentation part already exists"));
                }
                let key = id();
                let value = json!({"id":key,"location":target,"properties":input["properties"]});
                save(db, aid, "documentationparts", &key, &value)?;
                Ok((StatusCode::CREATED, value))
            }
            Method::PUT => {
                let query = url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
                    .collect::<std::collections::BTreeMap<_, _>>();
                let overwrite = match query.get("mode").map(|v| v.as_ref()) {
                    None | Some("merge") => false,
                    Some("overwrite") => true,
                    _ => return Err(invalid("Invalid documentation import mode")),
                };
                let fail = match query
                    .get("failonwarnings")
                    .or_else(|| query.get("failOnWarnings"))
                    .map(|v| v.as_ref())
                {
                    None | Some("false") => false,
                    Some("true") => true,
                    _ => return Err(invalid("Invalid failOnWarnings")),
                };
                Ok((StatusCode::OK, import(db, aid, input, overwrite, fail)?))
            }
            _ => Err(Error::unsupported("Documentation parts operation")),
        };
    }
    if p.len() != 5 {
        return Err(Error::unsupported("Documentation part path"));
    }
    let key = p[4];
    let mut value = resource(db, aid, "documentationparts", key)?;
    match *method {
        Method::GET => Ok((StatusCode::OK, value)),
        Method::PATCH => {
            for op in input["patchOperations"]
                .as_array()
                .ok_or_else(|| invalid("patchOperations is required"))?
            {
                if op["op"] != "replace" || op["path"] != "/properties" {
                    return Err(invalid("Only replace /properties is supported"));
                }
                properties(&op["value"])?;
                value["properties"] = op["value"].clone();
            }
            save(db, aid, "documentationparts", key, &value)?;
            Ok((StatusCode::OK, value))
        }
        Method::DELETE => {
            delete(db, aid, "documentationparts", key)?;
            Ok((StatusCode::NO_CONTENT, json!({})))
        }
        _ => Err(Error::unsupported("Documentation part operation")),
    }
}
