use super::*;

pub(super) fn assign(
    db: &Connection,
    aid: &str,
    document: &Value,
    operation: &Value,
    method: &mut Value,
    used: &mut BTreeSet<String>,
) -> Result<(), Error> {
    let Some(security) = operation
        .get("security")
        .filter(|value| value.is_array())
        .or_else(|| document.get("security").filter(|value| value.is_array()))
    else {
        return Ok(());
    };
    let security = security
        .as_array()
        .ok_or_else(|| invalid("Invalid security requirements"))?;
    if security.is_empty() {
        return Ok(());
    }
    if security.len() != 1 {
        return Err(Error::unsupported("Multiple security alternatives"));
    }
    let requirement = security[0]
        .as_object()
        .filter(|v| v.len() <= 2)
        .ok_or_else(|| Error::unsupported("Multiple security requirements"))?;
    for (name, scopes) in requirement {
        let scopes = scopes
            .as_array()
            .ok_or_else(|| invalid("Invalid security scopes"))?;
        let schemes = if document["swagger"] == "2.0" {
            &document["securityDefinitions"]
        } else {
            &document["components"]["securitySchemes"]
        };
        let scheme = resolve(
            document,
            schemes
                .get(name)
                .ok_or_else(|| Error::unsupported("Undefined OpenAPI security scheme"))?,
        )?;
        if scheme["type"] != "apiKey" {
            return Err(Error::unsupported(
                "OpenAPI authorizer security scheme type",
            ));
        }
        if scheme.get("x-amazon-apigateway-authorizer").is_none() {
            if scheme["in"] != "header"
                || !scheme["name"]
                    .as_str()
                    .is_some_and(|v| v.eq_ignore_ascii_case("x-api-key"))
                || !scopes.is_empty()
            {
                return Err(Error::unsupported(
                    "API key security requires the x-api-key header and no scopes",
                ));
            }
            method["apiKeyRequired"] = json!(true);
            continue;
        }
        if method["authorizationType"] != "NONE" {
            return Err(Error::unsupported("Multiple authorizers on one method"));
        }
        let extension = resolve(
            document,
            scheme
                .get("x-amazon-apigateway-authorizer")
                .ok_or_else(|| {
                    Error::unsupported("OpenAPI security scheme without an authorizer")
                })?,
        )?;
        let mut config = json!({"name":name,"authorizerResultTtlInSeconds":300});
        for (key, value) in extension
            .as_object()
            .ok_or_else(|| invalid("Invalid authorizer extension"))?
        {
            if ![
                "type",
                "authorizerUri",
                "authorizerCredentials",
                "identitySource",
                "identityValidationExpression",
                "authorizerResultTtlInSeconds",
                "providerARNs",
            ]
            .contains(&key.as_str())
            {
                return Err(Error::unsupported(&format!("OpenAPI authorizer {key}")));
            }
            config[key] = if key == "type" {
                json!(
                    value
                        .as_str()
                        .ok_or_else(|| invalid("Invalid authorizer type"))?
                        .to_ascii_uppercase()
                )
            } else {
                value.clone()
            };
        }
        if matches!(
            config["type"].as_str(),
            Some("TOKEN" | "COGNITO_USER_POOLS")
        ) && config.get("identitySource").is_none()
        {
            if scheme["in"] != "header" {
                return Err(invalid(
                    "Token authorizer requires a header security scheme",
                ));
            }
            config["identitySource"] = json!(format!(
                "method.request.header.{}",
                required(scheme, "name")?
            ));
        }
        if let Some(auth_type) = scheme.get("x-amazon-apigateway-authtype") {
            config["authType"] = auth_type.clone();
        }
        crate::apigateway::authorizers::configuration(&config)?;
        if !scopes.is_empty() && config["type"] != "COGNITO_USER_POOLS" {
            return Err(Error::unsupported("Lambda authorizer scopes"));
        }
        let matching = resources(db, aid, "authorizers")?
            .into_iter()
            .filter(|v| v["name"] == *name)
            .collect::<Vec<_>>();
        if matching.len() > 1 {
            return Err(invalid("Ambiguous authorizer name"));
        }
        let identifier = matching
            .first()
            .map(|v| required(v, "id").map(str::to_owned))
            .transpose()?
            .unwrap_or_else(id);
        config["id"] = json!(identifier);
        save(db, aid, "authorizers", &identifier, &config)?;
        used.insert(identifier.clone());
        method["authorizationType"] = json!(if config["type"] == "COGNITO_USER_POOLS" {
            "COGNITO_USER_POOLS"
        } else {
            "CUSTOM"
        });
        if !scopes.is_empty() {
            method["authorizationScopes"] = json!(scopes);
        }
        method["authorizerId"] = json!(identifier);
    }
    Ok(())
}

pub(super) fn export(
    document: &mut Value,
    snapshot: &Value,
    method: &Value,
    operation: &mut Value,
    swagger: bool,
    extensions: bool,
) -> Result<(), Error> {
    if method["apiKeyRequired"] == true {
        let scheme = json!({"type":"apiKey","in":"header","name":"x-api-key"});
        if swagger {
            if document.get("securityDefinitions").is_none() {
                document["securityDefinitions"] = json!({});
            }
            document["securityDefinitions"]["api_key"] = scheme;
        } else {
            if document.get("components").is_none() {
                document["components"] = json!({});
            }
            if document["components"].get("securitySchemes").is_none() {
                document["components"]["securitySchemes"] = json!({});
            }
            document["components"]["securitySchemes"]["api_key"] = scheme;
        }
        operation["security"] = json!([{"api_key":[]}]);
    }
    if !matches!(
        method["authorizationType"].as_str(),
        Some("CUSTOM" | "COGNITO_USER_POOLS")
    ) {
        return Ok(());
    }
    let identifier = required(method, "authorizerId")?;
    let config = snapshot["authorizers"]
        .as_array()
        .and_then(|v| v.iter().find(|v| v["id"] == identifier))
        .ok_or_else(|| Error::internal("Missing deployed authorizer"))?;
    let name = config["identitySource"]
        .as_str()
        .and_then(|v| v.strip_prefix("method.request.header."))
        .filter(|v| !v.contains(','))
        .unwrap_or("Authorization");
    let mut scheme = json!({"type":"apiKey","in":"header","name":name});
    if extensions {
        let mut value = config.clone();
        for key in ["id", "name", "authType"] {
            value.as_object_mut().expect("authorizer").remove(key);
        }
        value["type"] = json!(required(config, "type")?.to_ascii_lowercase());
        scheme["x-amazon-apigateway-authorizer"] = value;
        scheme["x-amazon-apigateway-authtype"] =
            config.get("authType").cloned().unwrap_or_else(|| {
                json!(if config["type"] == "COGNITO_USER_POOLS" {
                    "cognito_user_pools"
                } else {
                    "custom"
                })
            });
    }
    if swagger {
        if document.get("securityDefinitions").is_none() {
            document["securityDefinitions"] = json!({});
        }
        document["securityDefinitions"][identifier] = scheme;
    } else {
        if document.get("components").is_none() {
            document["components"] = json!({"securitySchemes":{}});
        }
        if document["components"].get("securitySchemes").is_none() {
            document["components"]["securitySchemes"] = json!({});
        }
        document["components"]["securitySchemes"][identifier] = scheme;
    }
    if operation.get("security").is_none() {
        operation["security"] = json!([{}]);
    }
    operation["security"][0][identifier] = method
        .get("authorizationScopes")
        .cloned()
        .unwrap_or(json!([]));
    Ok(())
}
