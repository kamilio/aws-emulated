use super::*;

pub(in crate::apigatewayv2) fn export(
    db: &Connection,
    ctx: &Context,
    uri: &Uri,
) -> Result<Response, Error> {
    let parts = uri.path().split('/').collect::<Vec<_>>();
    if parts.len() != 6 {
        return Err(missing());
    }
    let api_id = percent_encoding::percent_decode_str(parts[3])
        .decode_utf8()
        .map_err(|_| invalid("Invalid API ID"))?;
    let current = api(db, ctx, &api_id)?;
    if parts[5] != "OAS30" {
        return Err(invalid("Only OAS30 exports are supported"));
    }
    let query = url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
        .collect::<BTreeMap<_, _>>();
    let format = query
        .get("outputType")
        .map(|v| v.as_ref())
        .ok_or_else(|| invalid("outputType is required"))?;
    if !["JSON", "YAML"].contains(&format) {
        return Err(invalid("outputType must be JSON or YAML"));
    }
    if query.get("exportVersion").is_some_and(|v| v != "1.0") {
        return Err(invalid("Only exportVersion 1.0 is supported"));
    }
    let extensions = match query
        .get("includeExtensions")
        .map(|v| v.as_ref())
        .unwrap_or("true")
    {
        "true" => true,
        "false" => false,
        _ => return Err(invalid("Invalid includeExtensions")),
    };
    let stage = query.get("stageName").map(|v| v.as_ref());
    let (configuration, routes, integrations, authorizers) = if let Some(stage) = stage {
        let stage = resource(db, &api_id, "stages", stage)?;
        if let Some(deployment) = stage["deploymentId"].as_str() {
            let raw:String=db.query_row("SELECT snapshot FROM apigateway_resources WHERE api=?1 AND kind='deployments' AND id=?2",params![api_id,deployment],|r|r.get(0)).optional()?.ok_or_else(missing)?;
            let snapshot: Value = serde_json::from_str(&raw)?;
            (
                snapshot["api"].clone(),
                snapshot["routes"]
                    .as_array()
                    .cloned()
                    .ok_or_else(|| Error::internal("Invalid deployment snapshot"))?,
                snapshot["integrations"]
                    .as_array()
                    .cloned()
                    .ok_or_else(|| Error::internal("Invalid deployment snapshot"))?,
                snapshot["authorizers"]
                    .as_array()
                    .cloned()
                    .unwrap_or_default(),
            )
        } else {
            (current.clone(), Vec::new(), Vec::new(), Vec::new())
        }
    } else {
        (
            current.clone(),
            resources(db, &api_id, "routes")?
                .into_iter()
                .map(|(_, v)| v)
                .collect(),
            resources(db, &api_id, "integrations")?
                .into_iter()
                .map(|(_, v)| v)
                .collect(),
            resources(db, &api_id, "authorizers")?
                .into_iter()
                .map(|(_, v)| v)
                .collect(),
        )
    };
    let basepath = stage.filter(|v| *v != "$default").unwrap_or("");
    let version = if let Some(version) = current["version"].as_str().filter(|v| !v.is_empty()) {
        version.to_owned()
    } else {
        chrono::DateTime::parse_from_rfc3339(required(&current, "createdDate")?)
            .map_err(|_| Error::internal("Invalid API creation date"))?
            .format("%Y-%m-%d %H:%M:%SUTC")
            .to_string()
    };
    let mut document = json!({"openapi":"3.0.1","info":{"title":current["name"],"version":version},"servers":[{"url":format!("{}/_aws/apigateway/{}/{{basePath}}",ctx.endpoint,api_id),"variables":{"basePath":{"default":basepath}}}],"paths":{}});
    if let Some(description) = current.get("description") {
        document["info"]["description"] = description.clone();
    }
    if extensions {
        document["x-amazon-apigateway-importexport-version"] = json!("1.0");
        if let Some(tags) = current["tags"].as_object().filter(|v| !v.is_empty()) {
            document["tags"] = json!(
                tags.iter()
                    .map(|(name, value)| json!({"name":name,"x-amazon-apigateway-tag-value":value}))
                    .collect::<Vec<_>>()
            );
        }
        if let Some(cors) = configuration.get("corsConfiguration") {
            document["x-amazon-apigateway-cors"] = cors.clone();
        }
        if current["disableExecuteApiEndpoint"] == true {
            document["x-amazon-apigateway-endpoint-configuration"] =
                json!({"disableExecuteApiEndpoint":true});
        }
    }
    let mut counts = BTreeMap::<String, usize>::new();
    for route in &routes {
        if let Some(target) = route["target"].as_str() {
            *counts.entry(target.to_owned()).or_default() += 1;
        }
    }
    let mut components = json!({});
    for route in routes {
        let key = required(&route, "routeKey")?;
        let (method, path) = if key == "$default" {
            ("ANY", "$default")
        } else {
            key.split_once(' ')
                .ok_or_else(|| Error::internal("Invalid route key"))?
        };
        let operation_key = if method == "ANY" {
            "x-amazon-apigateway-any-method".to_owned()
        } else {
            method.to_ascii_lowercase()
        };
        let mut operation =
            json!({"responses":{"default":{"description":format!("Default response for {key}")}}});
        if route["authorizationType"] == "JWT" || route["authorizationType"] == "CUSTOM" {
            let id = required(&route, "authorizerId")?;
            let authorizer = authorizers
                .iter()
                .find(|v| v["authorizerId"] == id)
                .ok_or_else(|| Error::internal("Missing deployed authorizer"))?;
            let jwt = authorizer["authorizerType"] == "JWT";
            let mut scheme = if jwt {
                json!({"type":"oauth2","flows":{}})
            } else {
                json!({"type":"apiKey","name":"Authorization","in":"header"})
            };
            if extensions {
                let mut extension = json!({"type":if jwt { "jwt" } else { "request" }});
                for key in [
                    "jwtConfiguration",
                    "authorizerUri",
                    "authorizerPayloadFormatVersion",
                    "authorizerResultTtlInSeconds",
                    "enableSimpleResponses",
                ] {
                    if let Some(value) = authorizer.get(key) {
                        extension[key] = value.clone();
                    }
                }
                if let Some(sources) = authorizer["identitySource"].as_array() {
                    extension["identitySource"] = json!(
                        sources
                            .iter()
                            .filter_map(Value::as_str)
                            .collect::<Vec<_>>()
                            .join(",")
                    );
                }
                scheme["x-amazon-apigateway-authorizer"] = extension;
            }
            document["components"]["securitySchemes"][id] = scheme;
            operation["security"] =
                json!([{id:route.get("authorizationScopes").cloned().unwrap_or(json!([]))}]);
        }
        if key == "$default" {
            operation["isDefaultRoute"] = json!(true);
        }
        if let Some(name) = route.get("operationName") {
            operation["operationId"] = name.clone();
        }
        if extensions
            && let Some(target) = route["target"].as_str()
            && let Some(id) = target.strip_prefix("integrations/")
            && let Some(integration) = integrations.iter().find(|v| v["integrationId"] == id)
        {
            let mut extension = json!({});
            for (key, field) in [
                ("integrationType", "type"),
                ("integrationUri", "uri"),
                ("integrationMethod", "httpMethod"),
                ("payloadFormatVersion", "payloadFormatVersion"),
                ("timeoutInMillis", "timeoutInMillis"),
                ("connectionType", "connectionType"),
                ("connectionId", "connectionId"),
                ("tlsConfig", "tlsConfig"),
                ("requestParameters", "requestParameters"),
                ("description", "description"),
            ] {
                if let Some(value) = integration.get(key) {
                    extension[field] = if key == "integrationType" {
                        json!(
                            value
                                .as_str()
                                .ok_or_else(|| Error::internal("Invalid integration type"))?
                                .to_ascii_lowercase()
                        )
                    } else {
                        value.clone()
                    };
                }
            }
            if integration["integrationType"] == "HTTP_PROXY" {
                extension["payloadFormatVersion"] = json!("1.0");
            }
            operation["x-amazon-apigateway-integration"] = if counts[target] > 1 {
                components[id] = extension;
                json!({"$ref":format!("#/components/x-amazon-apigateway-integrations/{id}")})
            } else {
                extension
            };
        }
        document["paths"][path][operation_key] = operation;
    }
    if components.as_object().is_some_and(|v| !v.is_empty()) {
        document["components"]["x-amazon-apigateway-integrations"] = components;
    }
    let (content_type, body) = if format == "JSON" {
        ("application/json", serde_json::to_string(&document)?)
    } else {
        (
            "application/yaml",
            serde_yaml_ng::to_string(&document)
                .map_err(|_| Error::internal("Unable to serialize OpenAPI YAML"))?,
        )
    };
    Ok(([("content-type", content_type)], body).into_response())
}
