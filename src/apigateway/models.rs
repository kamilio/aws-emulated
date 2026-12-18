use super::*;
use std::collections::BTreeMap;

pub(super) fn url(aid: &str, name: &str) -> String {
    format!("https://apigateway.amazonaws.com/restapis/{aid}/models/{name}")
}
pub(super) fn name(value: &str) -> Result<(), Error> {
    if value.is_empty() || !value.bytes().all(|v| v.is_ascii_alphanumeric()) {
        return Err(invalid("Model names must be alphanumeric"));
    }
    Ok(())
}
pub(super) fn document(value: &Value) -> Result<Option<Value>, Error> {
    name(required(value, "name")?)?;
    let content = required(value, "contentType")?;
    if !content
        .split_once('/')
        .is_some_and(|(a, b)| !a.is_empty() && !b.is_empty())
        || content.chars().any(char::is_whitespace)
    {
        return Err(invalid("Invalid model content type"));
    }
    let Some(schema) = value.get("schema") else {
        return Ok(None);
    };
    let schema = schema
        .as_str()
        .ok_or_else(|| invalid("Invalid model schema"))?;
    if schema.len() > 400 * 1024 {
        return Err(invalid("Model schema exceeds 400 KiB"));
    }
    if schema.trim().is_empty() {
        return Ok(None);
    }
    let schema: Value =
        serde_json::from_str(schema).map_err(|_| invalid("Invalid model schema"))?;
    if !schema.is_object() {
        return Err(invalid("Expected a JSON Schema draft 4 object"));
    }
    Ok(Some(schema))
}
// Resolution is deliberately limited to the API's stored models. No network or file loading.
struct Schemas(BTreeMap<String, Value>);
impl jsonschema::Retrieve for Schemas {
    fn retrieve(
        &self,
        uri: &jsonschema::Uri<String>,
    ) -> Result<Value, Box<dyn std::error::Error + Send + Sync>> {
        self.0
            .get(uri.as_str())
            .cloned()
            .ok_or_else(|| "Model reference is outside this API or does not exist".into())
    }
}
pub(super) fn compile(
    aid: &str,
    model: &Value,
    models: &[Value],
) -> Result<Option<jsonschema::Validator>, Error> {
    let Some(schema) = document(model)? else {
        return Ok(None);
    };
    let mut schemas = BTreeMap::new();
    for other in models {
        if let Some(schema) = document(other)? {
            schemas.insert(url(aid, required(other, "name")?), schema);
        }
    }
    let address = url(aid, required(model, "name")?);
    schemas.insert(address.clone(), schema.clone());
    jsonschema::options()
        .with_draft(jsonschema::Draft::Draft4)
        .with_base_uri(address)
        .should_validate_formats(false)
        .with_retriever(Schemas(schemas))
        .build(&schema)
        .map(Some)
        .map_err(|_| invalid("Invalid or unresolved JSON Schema draft 4 model"))
}
pub(super) fn defaults(db: &Connection, aid: &str) -> Result<(), Error> {
    for (name, schema) in [
        ("Empty", json!({"type":"object"})),
        (
            "Error",
            json!({"type":"object","properties":{"message":{"type":"string"}}}),
        ),
    ] {
        save(
            db,
            aid,
            "models",
            name,
            &json!({"id":id(),"name":name,"contentType":"application/json","schema":schema.to_string()}),
        )?;
    }
    Ok(())
}
pub(super) fn attachments(db: &Connection, aid: &str, method: &Value) -> Result<(), Error> {
    if let Some(validator) = method["requestValidatorId"]
        .as_str()
        .filter(|v| !v.is_empty())
    {
        resource(db, aid, "requestvalidators", validator)
            .map_err(|_| invalid("Invalid request validator identifier"))?;
    }
    mappings(db, aid, method.get("requestModels"))?;
    for response in method["methodResponses"]
        .as_object()
        .into_iter()
        .flat_map(|v| v.values())
    {
        mappings(db, aid, response.get("responseModels"))?;
    }
    Ok(())
}
pub(super) fn mappings(db: &Connection, aid: &str, value: Option<&Value>) -> Result<(), Error> {
    if let Some(value) = value {
        for (content, name) in value
            .as_object()
            .ok_or_else(|| invalid("Invalid model mapping"))?
        {
            if content.is_empty() {
                return Err(invalid("Invalid model mapping content type"));
            }
            let name = name.as_str().ok_or_else(|| invalid("Invalid model name"))?;
            resource(db, aid, "models", name).map_err(|_| invalid("Invalid model identifier"))?;
        }
    }
    Ok(())
}
fn validator(value: &Value) -> Result<(), Error> {
    if value
        .get("name")
        .is_some_and(|v| v.as_str().is_none_or(|v| v.len() > 1024))
    {
        return Err(invalid("Invalid request validator name"));
    }
    for key in ["validateRequestBody", "validateRequestParameters"] {
        if !value[key].is_boolean() {
            return Err(invalid("Invalid request validator flags"));
        }
    }
    Ok(())
}
// AWS's default template is an editable sample, with literal example values.
// Resolve references only against persisted models in this API.
fn sample(
    schema: &Value,
    base: &url::Url,
    schemas: &BTreeMap<String, Value>,
    active: &mut Vec<String>,
    remaining: &mut usize,
    depth: usize,
) -> Result<Value, Error> {
    if depth >= 64 || *remaining == 0 {
        return Err(invalid("Model template is too complex"));
    }
    *remaining -= 1;
    if schema.get("id").is_some() {
        return Err(Error::unsupported("Model template schema id scopes"));
    }
    if let Some(reference) = schema["$ref"].as_str() {
        let mut address = base
            .join(reference)
            .map_err(|_| invalid("Invalid model template reference"))?;
        let identity = address.to_string();
        if active.contains(&identity) {
            return Ok(Value::Null);
        }
        let pointer = percent_encoding::percent_decode_str(address.fragment().unwrap_or_default())
            .decode_utf8()
            .map_err(|_| invalid("Invalid model template reference"))?
            .into_owned();
        address.set_fragment(None);
        let target = schemas
            .get(address.as_str())
            .and_then(|root| root.pointer(&pointer))
            .ok_or_else(|| invalid("Unresolved model template reference"))?;
        active.push(identity);
        let result = sample(target, &address, schemas, active, remaining, depth + 1);
        active.pop();
        return result;
    }
    if ["allOf", "anyOf", "oneOf", "not"]
        .iter()
        .any(|key| schema.get(key).is_some())
    {
        return Err(Error::unsupported("Composed model templates"));
    }
    if let Some(value) = schema.get("default").or_else(|| schema["enum"].get(0)) {
        return Ok(value.clone());
    }
    if schema["type"].is_array() {
        return Err(Error::unsupported("Union model templates"));
    }
    let kind = schema["type"].as_str().unwrap_or_else(|| {
        if schema.get("properties").is_some() {
            "object"
        } else if schema.get("items").is_some() {
            "array"
        } else {
            "null"
        }
    });
    match kind {
        "object" => {
            let mut value = serde_json::Map::new();
            if let Some(properties) = schema["properties"].as_object() {
                for (key, property) in properties {
                    value.insert(
                        key.clone(),
                        sample(property, base, schemas, active, remaining, depth + 1)?,
                    );
                }
            }
            Ok(Value::Object(value))
        }
        "array" => {
            let mut items = Vec::new();
            match schema.get("items") {
                Some(Value::Array(tuple)) => {
                    for item in tuple {
                        items.push(sample(item, base, schemas, active, remaining, depth + 1)?);
                    }
                }
                Some(item) => {
                    items.push(sample(item, base, schemas, active, remaining, depth + 1)?);
                }
                None => {}
            }
            Ok(Value::Array(items))
        }
        "string" => Ok(json!("foo")),
        "number" => Ok(json!(1.5)),
        "integer" => Ok(json!(1)),
        "boolean" => Ok(json!(true)),
        _ => Ok(Value::Null),
    }
}
fn template(db: &Connection, aid: &str, model: &Value) -> Result<String, Error> {
    let schema = document(model)?.unwrap_or_else(|| json!({"type":"object"}));
    let mut schemas = BTreeMap::new();
    for other in resources(db, aid, "models")? {
        if let Some(schema) = document(&other)? {
            schemas.insert(url(aid, required(&other, "name")?), schema);
        }
    }
    let base = url::Url::parse(&url(aid, required(model, "name")?))
        .map_err(|_| invalid("Invalid model template URL"))?;
    let value = sample(&schema, &base, &schemas, &mut Vec::new(), &mut 10000, 0)?;
    // JSON escapes preserve model text without interpreting it as VTL directives.
    let body = serde_json::to_string_pretty(&value)
        .expect("JSON value")
        .replace('$', "\\u0024")
        .replace('#', "\\u0023");
    let template = format!("#set($inputRoot = $input.path('$'))\n{body}");
    if template.len() > 300 * 1024 {
        return Err(invalid("Model template exceeds 300 KiB"));
    }
    Ok(template)
}
#[allow(clippy::too_many_arguments)]
pub(super) fn control(
    db: &Connection,
    ctx: &Context,
    aid: &str,
    method: &Method,
    uri: &Uri,
    p: &[&str],
    input: &Value,
) -> Result<(StatusCode, Value), Error> {
    let kind = p[2];
    let model = kind == "models";
    if p.len() == 3 {
        return match *method {
            Method::GET => Ok((StatusCode::OK, page(ctx, uri, resources(db, aid, kind)?)?)),
            Method::POST => {
                let mut value = input.clone();
                value["id"] = json!(id());
                let key = if model {
                    required(&value, "name")?.to_owned()
                } else {
                    required(&value, "id")?.to_owned()
                };
                if model {
                    if resource(db, aid, kind, &key).is_ok() {
                        return Err(conflict("Model already exists"));
                    }
                    compile(aid, &value, &resources(db, aid, kind)?)?;
                } else {
                    for k in ["validateRequestBody", "validateRequestParameters"] {
                        value
                            .as_object_mut()
                            .expect("input")
                            .entry(k)
                            .or_insert(json!(false));
                    }
                    validator(&value)?;
                }
                save(db, aid, kind, &key, &value)?;
                Ok((StatusCode::CREATED, value))
            }
            _ => Err(Error::unsupported("Model or request validator operation")),
        };
    }
    if model && p.len() == 5 && p[4] == "default_template" && *method == Method::GET {
        let value = resource(db, aid, kind, p[3])?;
        return Ok((StatusCode::OK, json!({"value":template(db, aid, &value)?})));
    }
    if p.len() != 4 {
        return Err(Error::unsupported("Model template generation"));
    }
    let key = p[3];
    let mut value = resource(db, aid, kind, key)?;
    match *method {
        Method::GET => {
            if model
                && url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
                    .any(|(k, v)| k == "flatten" && v == "true")
            {
                return Err(Error::unsupported("Flattened model schemas"));
            }
            Ok((StatusCode::OK, value))
        }
        Method::PATCH => {
            validation::patch(
                &mut value,
                input,
                if model {
                    &["description", "schema"]
                } else {
                    &["name", "validateRequestBody", "validateRequestParameters"]
                },
            )?;
            if model {
                compile(aid, &value, &resources(db, aid, kind)?)?;
            } else {
                validator(&value)?;
            }
            save(db, aid, kind, key, &value)?;
            Ok((StatusCode::OK, value))
        }
        Method::DELETE => {
            for node in resources(db, aid, "resources")? {
                for method in node["resourceMethods"]
                    .as_object()
                    .into_iter()
                    .flat_map(|v| v.values())
                {
                    if !model && method["requestValidatorId"] == key {
                        return Err(conflict("Request validator is referenced by a method"));
                    }
                    if model
                        && (method["requestModels"]
                            .as_object()
                            .into_iter()
                            .flat_map(|v| v.values())
                            .any(|v| v == key)
                            || method["methodResponses"]
                                .as_object()
                                .into_iter()
                                .flat_map(|v| v.values())
                                .any(|v| {
                                    v["responseModels"]
                                        .as_object()
                                        .into_iter()
                                        .flat_map(|v| v.values())
                                        .any(|v| v == key)
                                }))
                    {
                        return Err(conflict("Model is referenced by a method"));
                    }
                }
            }
            delete(db, aid, kind, key)?;
            Ok((StatusCode::ACCEPTED, json!({})))
        }
        _ => Err(Error::unsupported("Model or request validator operation")),
    }
}
