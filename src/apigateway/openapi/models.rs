#![allow(clippy::too_many_arguments)]
use super::*;
use crate::apigateway::models;

fn rewrite(value: &mut Value, from: &str, to: &str) {
    match value {
        Value::Object(values) => {
            if let Some(Value::String(reference)) = values.get_mut("$ref")
                && let Some(tail) = reference.strip_prefix(from)
            {
                let tail = if from.starts_with('#') {
                    tail.split_once('/')
                        .map(|(name, path)| format!("{name}#/{path}"))
                        .unwrap_or_else(|| tail.to_owned())
                } else {
                    tail.replacen("#/", "/", 1)
                };
                *reference = format!("{to}{tail}");
            }
            for value in values.values_mut() {
                rewrite(value, from, to);
            }
        }
        Value::Array(values) => {
            for value in values {
                rewrite(value, from, to);
            }
        }
        _ => {}
    }
}
fn imported_schema(aid: &str, value: &Value) -> Value {
    let mut value = value.clone();
    for prefix in ["#/definitions/", "#/components/schemas/"] {
        rewrite(&mut value, prefix, &models::url(aid, ""));
    }
    value
}
pub(super) fn definitions(
    db: &Connection,
    ctx: &Context,
    aid: &str,
    document: &Value,
) -> Result<(BTreeSet<String>, BTreeSet<String>), Error> {
    let mut names = BTreeSet::new();
    let mut validators = BTreeSet::new();
    let schemas = if document["swagger"] == "2.0" {
        document.get("definitions")
    } else {
        document["components"].get("schemas")
    };
    if let Some(schemas) = schemas {
        for (name, schema) in schemas
            .as_object()
            .ok_or_else(|| invalid("Invalid model definitions"))?
        {
            models::name(name)?;
            let schema = imported_schema(aid, schema);
            let old = resource(db, aid, "models", name).ok();
            let model = json!({"id":old.as_ref().and_then(|v|v["id"].as_str()).map(str::to_owned).unwrap_or_else(id),"name":name,"contentType":"application/json","schema":schema.to_string()});
            models::document(&model)?;
            save(db, aid, "models", name, &model)?;
            names.insert(name.clone());
        }
    }
    // Register all siblings before compiling so recursive and forward references resolve.
    let all = resources(db, aid, "models")?;
    for model in all
        .iter()
        .filter(|v| v["name"].as_str().is_some_and(|n| names.contains(n)))
    {
        models::compile(aid, model, &all)?;
    }
    if let Some(definitions) = document.get("x-amazon-apigateway-request-validators") {
        for (name, config) in definitions
            .as_object()
            .ok_or_else(|| invalid("Invalid request validators"))?
        {
            if !config.is_object() {
                return Err(invalid("Invalid request validator definition"));
            }
            let existing = resources(db, aid, "requestvalidators")?
                .into_iter()
                .find(|v| v["name"] == *name);
            let input = json!({"name":name,"validateRequestBody":config.get("validateRequestBody").unwrap_or(&Value::Bool(false)),"validateRequestParameters":config.get("validateRequestParameters").unwrap_or(&Value::Bool(false))});
            let result = if let Some(mut existing) = existing {
                for key in ["validateRequestBody", "validateRequestParameters"] {
                    if !input[key].is_boolean() {
                        return Err(invalid("Invalid request validator flags"));
                    }
                    existing[key] = input[key].clone();
                }
                save(
                    db,
                    aid,
                    "requestvalidators",
                    required(&existing, "id")?,
                    &existing,
                )?;
                existing
            } else {
                call(
                    db,
                    ctx,
                    &Method::POST,
                    &format!("/restapis/{aid}/requestvalidators"),
                    &input,
                )?
            };
            validators.insert(required(&result, "id")?.to_owned());
        }
    }
    Ok((names, validators))
}
pub(super) fn assign_validator(
    db: &Connection,
    aid: &str,
    document: &Value,
    operation: &Value,
    method: &mut Value,
) -> Result<(), Error> {
    if let Some(name) = operation
        .get("x-amazon-apigateway-request-validator")
        .or_else(|| document.get("x-amazon-apigateway-request-validator"))
    {
        let name = name
            .as_str()
            .ok_or_else(|| invalid("Invalid request validator name"))?;
        let validator = resources(db, aid, "requestvalidators")?
            .into_iter()
            .find(|v| v["name"] == name)
            .ok_or_else(|| invalid("Undefined request validator"))?;
        method["requestValidatorId"] = validator["id"].clone();
    }
    Ok(())
}
pub(super) fn mapping(
    db: &Connection,
    aid: &str,
    schema: &Value,
    key: &str,
    used: &mut BTreeSet<String>,
) -> Result<Value, Error> {
    if let Some(reference) = schema["$ref"].as_str() {
        for prefix in ["#/definitions/", "#/components/schemas/"] {
            if let Some(name) = reference.strip_prefix(prefix).filter(|n| !n.contains('/')) {
                resource(db, aid, "models", name)
                    .map_err(|_| invalid("Undefined request model"))?;
                used.insert(name.to_owned());
                return Ok(json!(name));
            }
        }
    }
    let digest = ring::digest::digest(&ring::digest::SHA256, key.as_bytes());
    let name = format!(
        "Model{}",
        digest.as_ref()[..12]
            .iter()
            .map(|v| format!("{v:02x}"))
            .collect::<String>()
    );
    let existing = resource(db, aid, "models", &name).ok();
    let value = json!({"id":existing.as_ref().and_then(|v|v["id"].as_str()).map(str::to_owned).unwrap_or_else(id),"name":name,"contentType":"application/json","schema":imported_schema(aid,schema).to_string()});
    models::compile(aid, &value, &resources(db, aid, "models")?)?;
    save(db, aid, "models", &name, &value)?;
    used.insert(name.clone());
    Ok(json!(name))
}
pub(super) fn body(
    db: &Connection,
    aid: &str,
    document: &Value,
    operation: &Value,
    key: &str,
    used: &mut BTreeSet<String>,
    method: &mut Value,
) -> Result<(), Error> {
    if let Some(body) = operation.get("requestBody") {
        let body = resolve(document, body)?;
        let content = body["content"]
            .as_object()
            .ok_or_else(|| invalid("Invalid request body content"))?;
        for (media, value) in content {
            if let Some(schema) = value.get("schema") {
                if method.get("requestModels").is_none() {
                    method["requestModels"] = json!({});
                }
                method["requestModels"][media] =
                    mapping(db, aid, schema, &format!("{key}:{media}"), used)?;
            }
        }
    }
    Ok(())
}
pub(super) fn swagger_body(
    db: &Connection,
    aid: &str,
    document: &Value,
    operation: &Value,
    schema: &Value,
    key: &str,
    used: &mut BTreeSet<String>,
    field: &str,
    method: &mut Value,
) -> Result<(), Error> {
    let media = if field == "requestModels" {
        "consumes"
    } else {
        "produces"
    };
    let types = operation
        .get(media)
        .or_else(|| document.get(media))
        .cloned()
        .unwrap_or(json!(["application/json"]));
    for media in types
        .as_array()
        .ok_or_else(|| invalid("Invalid media types"))?
    {
        let media = media
            .as_str()
            .ok_or_else(|| invalid("Invalid media type"))?;
        if method.get(field).is_none() {
            method[field] = json!({});
        }
        method[field][media] = mapping(db, aid, schema, key, used)?;
    }
    Ok(())
}
pub(super) fn export_definitions(
    document: &mut Value,
    snapshot: &Value,
    aid: &str,
    swagger: bool,
) -> Result<(), Error> {
    let prefix = if swagger {
        "#/definitions/"
    } else {
        "#/components/schemas/"
    };
    let mut schemas = json!({});
    for model in snapshot["models"].as_array().into_iter().flatten() {
        if let Some(mut schema) = models::document(model)? {
            rewrite(&mut schema, &models::url(aid, ""), prefix);
            schemas[required(model, "name")?] = schema;
        }
    }
    if !schemas.as_object().expect("schemas").is_empty() {
        if swagger {
            document["definitions"] = schemas;
        } else {
            if document.get("components").is_none() {
                document["components"] = json!({});
            }
            document["components"]["schemas"] = schemas;
        }
    }
    Ok(())
}
pub(super) fn export_method(
    document: &mut Value,
    snapshot: &Value,
    method: &Value,
    operation: &mut Value,
    swagger: bool,
) -> Result<(), Error> {
    if let Some(id) = method["requestValidatorId"]
        .as_str()
        .filter(|v| !v.is_empty())
    {
        let validator = snapshot["requestValidators"]
            .as_array()
            .and_then(|v| v.iter().find(|v| v["id"] == id))
            .ok_or_else(|| invalid("Missing deployed request validator"))?;
        // IDs also distinguish validators that happen to share their display name.
        if document
            .get("x-amazon-apigateway-request-validators")
            .is_none()
        {
            document["x-amazon-apigateway-request-validators"] = json!({});
        }
        document["x-amazon-apigateway-request-validators"][id] = json!({"validateRequestBody":validator["validateRequestBody"],"validateRequestParameters":validator["validateRequestParameters"]});
        operation["x-amazon-apigateway-request-validator"] = json!(id);
    }
    export_mapping(method.get("requestModels"), operation, swagger, true)?;
    let mut produces = BTreeSet::new();
    for (code, response) in method["methodResponses"].as_object().into_iter().flatten() {
        produces.extend(
            response["responseModels"]
                .as_object()
                .into_iter()
                .flat_map(|v| v.keys())
                .cloned(),
        );
        export_mapping(
            response.get("responseModels"),
            &mut operation["responses"][code],
            swagger,
            false,
        )?;
    }
    if swagger && !produces.is_empty() {
        operation["produces"] = json!(produces);
    }
    Ok(())
}
fn export_mapping(
    models: Option<&Value>,
    operation: &mut Value,
    swagger: bool,
    request: bool,
) -> Result<(), Error> {
    let Some(models) = models.and_then(Value::as_object).filter(|v| !v.is_empty()) else {
        return Ok(());
    };
    let prefix = if swagger {
        "#/definitions/"
    } else {
        "#/components/schemas/"
    };
    if swagger {
        let first = models.values().next().expect("model");
        if models.values().any(|v| v != first) {
            return Err(Error::unsupported(
                "Swagger export of different models for different content types; use oas30",
            ));
        }
        let schema = json!({"$ref":format!("{prefix}{}",first.as_str().ok_or_else(||invalid("Invalid model"))?)});
        if request {
            operation["consumes"] = json!(models.keys().collect::<Vec<_>>());
            if operation.get("parameters").is_none() {
                operation["parameters"] = json!([]);
            }
            operation["parameters"]
                .as_array_mut()
                .expect("parameters")
                .push(json!({"name":"body","in":"body","schema":schema}));
        } else {
            operation["schema"] = schema;
        }
    } else {
        let mut content = json!({});
        for (media, name) in models {
            content[media] = json!({"schema":{"$ref":format!("{prefix}{}",name.as_str().ok_or_else(||invalid("Invalid model"))?)}});
        }
        if request {
            operation["requestBody"] = json!({"content":content});
        } else {
            operation["content"] = content;
        }
    }
    Ok(())
}
