use super::*;

pub(in crate::apigateway) fn export(
    db: &Connection,
    ctx: &Context,
    uri: &Uri,
    headers: &HeaderMap,
) -> Result<Response, Error> {
    let parts = uri
        .path()
        .trim_matches('/')
        .split('/')
        .map(decode)
        .collect::<Result<Vec<_>, _>>()?;
    if parts.len() != 6 || parts[2] != "stages" || parts[4] != "exports" {
        return Err(missing());
    }
    let aid = &parts[1];
    api(db, ctx, aid)?;
    let swagger = match parts[5].as_str() {
        "swagger" => true,
        "oas30" => false,
        _ => return Err(invalid("Export type must be swagger or oas30")),
    };
    let yaml = match headers
        .get("accept")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/json")
    {
        "application/json" | "*/*" => false,
        "application/yaml" | "application/x-yaml" | "text/yaml" => true,
        _ => {
            return Err(invalid(
                "Export accepts application/json or application/yaml",
            ));
        }
    };
    let query = url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
        .collect::<BTreeMap<_, _>>();
    let integrations = query.get("extensions").is_some_and(|v| {
        v.split(',')
            .any(|v| ["integrations", "apigateway"].contains(&v))
    });
    let stage = resource(db, aid, "stages", &parts[3])?;
    let raw: String = db.query_row("SELECT snapshot FROM rest_gateway_resources WHERE api=?1 AND kind='deployments' AND id=?2",params![aid,required(&stage,"deploymentId")?],|r|r.get(0)).optional()?.ok_or_else(missing)?;
    let snapshot: Value = serde_json::from_str(&raw)?;
    let configuration = &snapshot["api"];
    let mut document = json!({"info":{"title":configuration["name"],"version":configuration["version"].as_str().unwrap_or("1.0")},"paths":{}});
    if let Some(v) = configuration.get("description") {
        document["info"]["description"] = v.clone();
    }
    let base = format!("/_aws/apigateway-rest/{aid}/{}", parts[3]);
    if swagger {
        document["swagger"] = json!("2.0");
        let endpoint =
            url::Url::parse(&ctx.endpoint).map_err(|_| Error::internal("Invalid endpoint"))?;
        document["host"] =
            json!(endpoint[url::Position::BeforeHost..url::Position::AfterPort].to_owned());
        document["schemes"] = json!([endpoint.scheme()]);
        document["basePath"] = json!(base);
    } else {
        document["openapi"] = json!("3.0.1");
        document["servers"] = json!([{"url":format!("{}{base}",ctx.endpoint)}]);
    }
    if integrations {
        document["x-amazon-apigateway-importexport-version"] = json!("1.0");
        document["x-amazon-apigateway-binary-media-types"] =
            configuration["binaryMediaTypes"].clone();
        document["x-amazon-apigateway-api-key-source"] = configuration["apiKeySource"].clone();
        document["x-amazon-apigateway-endpoint-configuration"] =
            json!({"disableExecuteApiEndpoint":configuration["disableExecuteApiEndpoint"]});
        if let Some(size) = configuration["minimumCompressionSize"].as_u64() {
            document["x-amazon-apigateway-minimum-compression-size"] = json!(size);
        }
        if let Some(policy) = configuration["policy"].as_str() {
            document["x-amazon-apigateway-policy"] = serde_json::from_str(policy)?;
        }
    }
    models::export_definitions(&mut document, &snapshot, aid, swagger)?;
    for node in snapshot["resources"]
        .as_array()
        .ok_or_else(|| Error::internal("Invalid deployment resources"))?
    {
        let path = required(node, "path")?;
        let methods = node["resourceMethods"]
            .as_object()
            .ok_or_else(|| Error::internal("Invalid deployment methods"))?;
        if methods.is_empty() {
            continue;
        }
        document["paths"][path] = json!({});
        for (verb, method) in methods {
            let key = if verb == "ANY" {
                "x-amazon-apigateway-any-method".to_owned()
            } else {
                verb.to_ascii_lowercase()
            };
            let mut operation = json!({"responses":{}});
            if let Some(name) = method.get("operationName") {
                operation["operationId"] = name.clone();
            }
            let mut parameters = Vec::new();
            if let Some(values) = method["requestParameters"].as_object() {
                for (key, required) in values {
                    let (location, name) = key
                        .strip_prefix("method.request.")
                        .and_then(|v| v.split_once('.'))
                        .ok_or_else(|| Error::internal("Invalid method parameter"))?;
                    let mut parameter = json!({"name":name,"in":if location == "querystring" {"query"} else {location},"required":required});
                    if swagger {
                        parameter["type"] = json!("string");
                    } else {
                        parameter["schema"] = json!({"type":"string"});
                    }
                    parameters.push(parameter);
                }
            }
            if !parameters.is_empty() {
                operation["parameters"] = json!(parameters);
            }
            if let Some(responses) = method["methodResponses"].as_object() {
                for (code, response) in responses {
                    let mut value = json!({"description":format!("Response {code}")});
                    if let Some(fields) = response["responseParameters"].as_object() {
                        let mut headers = json!({});
                        for key in fields.keys() {
                            if let Some(name) = key.strip_prefix("method.response.header.") {
                                headers[name] = if swagger {
                                    json!({"type":"string"})
                                } else {
                                    json!({"schema":{"type":"string"}})
                                };
                            }
                        }
                        if headers.as_object().is_some_and(|v| !v.is_empty()) {
                            value["headers"] = headers;
                        }
                    }
                    operation["responses"][code] = value;
                }
            }
            if operation["responses"]
                .as_object()
                .is_some_and(|v| v.is_empty())
            {
                operation["responses"]["default"] = json!({"description":"Proxy response"});
            }
            if integrations && let Some(integration) = method.get("methodIntegration") {
                let mut integration = integration.clone();
                if let Some(responses) = integration
                    .as_object_mut()
                    .expect("integration")
                    .remove("integrationResponses")
                {
                    let mut mapped = json!({});
                    for response in responses.as_object().into_iter().flat_map(|v| v.values()) {
                        let mut response = response.clone();
                        let pattern = response
                            .as_object_mut()
                            .expect("response")
                            .remove("selectionPattern")
                            .and_then(|v| v.as_str().map(str::to_owned))
                            .filter(|v| !v.is_empty())
                            .unwrap_or_else(|| "default".into());
                        if mapped.get(&pattern).is_some() {
                            return Err(Error::unsupported(
                                "Exporting duplicate integration response patterns",
                            ));
                        }
                        mapped[pattern] = response;
                    }
                    integration["responses"] = mapped;
                }
                for key in ["type", "passthroughBehavior"] {
                    if let Some(value) = integration.get_mut(key) {
                        *value = json!(value.as_str().unwrap_or_default().to_ascii_lowercase());
                    }
                }
                operation["x-amazon-apigateway-integration"] = integration;
            }
            models::export_method(&mut document, &snapshot, method, &mut operation, swagger)?;
            authorizers::export(
                &mut document,
                &snapshot,
                method,
                &mut operation,
                swagger,
                integrations,
            )?;
            document["paths"][path][key] = operation;
        }
    }
    if let Some(version) = stage["documentationVersion"].as_str() {
        let snapshot = versions::export(db, aid, version)?;
        versions::annotate(&mut document, &snapshot);
        if query.get("extensions").is_some_and(|v| {
            v.split(',').any(|ext| matches!(ext, "documentation" | "apigateway"))
        }) {
            document["x-amazon-apigateway-documentation"] = snapshot;
        }
    }
    let content = if yaml {
        serde_yaml_ng::to_string(&document)
            .map_err(|_| Error::internal("Export serialization failed"))?
    } else {
        serde_json::to_string_pretty(&document)?
    };
    Ok((
        StatusCode::OK,
        [
            (
                "content-type",
                if yaml {
                    "application/yaml"
                } else {
                    "application/json"
                }
                .to_owned(),
            ),
            (
                "content-disposition",
                format!(
                    "attachment; filename=\"api-{}.{}\"",
                    parts[5],
                    if yaml { "yaml" } else { "json" }
                ),
            ),
        ],
        content,
    )
        .into_response())
}
