mod export;
use super::*;
pub(super) use export::export;
use std::collections::{BTreeMap, BTreeSet};

struct Definition {
    api_input: Value,
    imported: Vec<(Value, Option<(Option<String>, Value)>)>,
    authorizers: BTreeMap<String, Value>,
    warnings: Vec<String>,
}

fn parse(uri: &Uri, input: &Value) -> Result<Definition, Error> {
    let body = required(input, "body")?;
    if body.len() > 6 * 1024 * 1024 {
        return Err(invalid("OpenAPI definition exceeds 6 MiB"));
    }
    let document: Value =
        serde_yaml_ng::from_str(body).map_err(|_| invalid("Invalid OpenAPI JSON or YAML"))?;
    if !document["openapi"]
        .as_str()
        .is_some_and(|v| v.starts_with("3.0."))
    {
        return Err(invalid("HTTP APIs require an OpenAPI 3.0 definition"));
    }
    let mut api_input = json!({"name":required(&document["info"],"title")?});
    for (source, target) in [("description", "description"), ("version", "version")] {
        if let Some(value) = document["info"].get(source) {
            api_input[target] = value.clone();
        }
    }
    if let Some(cors) = document.get("x-amazon-apigateway-cors") {
        api_input["corsConfiguration"] = cors.clone();
    }
    if let Some(endpoint) = document.get("x-amazon-apigateway-endpoint-configuration") {
        for (key, value) in endpoint
            .as_object()
            .ok_or_else(|| invalid("Invalid endpoint configuration"))?
        {
            if key != "disableExecuteApiEndpoint" {
                return Err(Error::unsupported(key));
            }
            api_input[key] = value.clone();
        }
    }
    for key in document
        .as_object()
        .expect("OpenAPI object")
        .keys()
        .filter(|v| v.starts_with("x-amazon-apigateway-"))
    {
        if ![
            "x-amazon-apigateway-cors",
            "x-amazon-apigateway-endpoint-configuration",
            "x-amazon-apigateway-importexport-version",
        ]
        .contains(&key.as_str())
        {
            return Err(Error::unsupported(key));
        }
    }
    let query = url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
        .collect::<BTreeMap<_, _>>();
    let mode = query
        .get("basepath")
        .map(|v| v.as_ref())
        .unwrap_or("ignore");
    if !["ignore", "prepend", "split"].contains(&mode) {
        return Err(invalid("Invalid basepath"));
    }
    let fail = match query
        .get("failOnWarnings")
        .map(|v| v.as_ref())
        .unwrap_or("false")
    {
        "true" => true,
        "false" => false,
        _ => return Err(invalid("Invalid failOnWarnings")),
    };
    let prefix = basepath(&document, mode)?;
    let empty = json!({});
    let paths = document
        .get("paths")
        .unwrap_or(&empty)
        .as_object()
        .ok_or_else(|| invalid("paths must be an object"))?;
    let mut warnings = Vec::new();
    let mut imported = Vec::new();
    let mut authorizers = BTreeMap::new();
    for (path, item) in paths {
        if !path.starts_with('/') && path != "$default" {
            return Err(invalid("OpenAPI paths must start with /"));
        }
        let item = resolve(&document, item)?;
        let item = item
            .as_object()
            .ok_or_else(|| invalid("Invalid OpenAPI path item"))?;
        for (verb, operation) in item {
            let verb = verb.to_ascii_lowercase();
            if ["parameters", "summary", "description", "$ref"].contains(&verb.as_str()) {
                continue;
            }
            if ![
                "get",
                "post",
                "put",
                "patch",
                "delete",
                "head",
                "options",
                "x-amazon-apigateway-any-method",
            ]
            .contains(&verb.as_str())
            {
                warnings.push(format!(
                    "Ignoring unsupported path operation {verb} on {path}"
                ));
                continue;
            }
            let operation = resolve(&document, operation)?;
            if !operation.is_object() {
                return Err(invalid("Invalid OpenAPI operation"));
            }
            for key in operation
                .as_object()
                .expect("operation")
                .keys()
                .filter(|v| v.starts_with("x-amazon-apigateway-"))
            {
                if key != "x-amazon-apigateway-integration" {
                    return Err(Error::unsupported(key));
                }
            }
            if operation.get("servers").is_some() || item.get("servers").is_some() {
                return Err(Error::unsupported("Operation/path server overrides"));
            }
            let default = path == "$default"
                || operation
                    .get("isDefaultRoute")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
            if operation
                .get("isDefaultRoute")
                .is_some_and(|v| !v.is_boolean())
            {
                return Err(invalid("isDefaultRoute must be a boolean"));
            }
            if default && verb != "x-amazon-apigateway-any-method" {
                return Err(invalid(
                    "isDefaultRoute requires x-amazon-apigateway-any-method",
                ));
            }
            let route_key = if default && verb == "x-amazon-apigateway-any-method" {
                "$default".to_owned()
            } else {
                format!(
                    "{} {prefix}{path}",
                    if verb == "x-amazon-apigateway-any-method" {
                        "ANY".into()
                    } else {
                        verb.to_ascii_uppercase()
                    }
                )
            };
            let mut route = json!({"routeKey":route_key});
            if let Some((name, configuration, scopes)) = security(&document, operation)? {
                route["authorizationType"] =
                    json!(if configuration["authorizerType"] == "REQUEST" {
                        "CUSTOM"
                    } else {
                        "JWT"
                    });
                route["authorizerId"] = json!(name);
                route["authorizationScopes"] = scopes;
                authorizers.insert(name, configuration);
            }
            if let Some(name) = operation.get("operationId") {
                route["operationName"] = name.clone();
            }
            let integration = operation
                .get("x-amazon-apigateway-integration")
                .map(|v| {
                    Ok::<_, Error>((
                        v["$ref"].as_str().map(str::to_owned),
                        integration(&document, v)?,
                    ))
                })
                .transpose()?;
            imported.push((route, integration));
        }
    }
    if fail && !warnings.is_empty() {
        return Err(invalid(format!("Import warnings: {}", warnings.join("; "))));
    }
    Ok(Definition {
        api_input,
        imported,
        authorizers,
        warnings,
    })
}

#[cfg(all(feature = "discovery", feature = "servicediscovery"))]
pub(super) fn integrations(uri: &Uri, input: &Value) -> Result<Vec<Value>, Error> {
    Ok(parse(uri, input)?
        .imported
        .into_iter()
        .filter_map(|(_, integration)| integration.map(|(_, value)| value))
        .collect())
}

pub(super) fn import(
    db: &Connection,
    ctx: &Context,
    uri: &Uri,
    api_id: Option<&str>,
    input: &Value,
    zones: &[Value],
) -> Result<(StatusCode, Value), Error> {
    if let Some(api_id) = api_id {
        api(db, ctx, api_id)?;
    }
    let Definition {
        mut api_input,
        imported,
        authorizers,
        warnings,
    } = parse(uri, input)?;
    // Reimport replaces the definition, but stages and their immutable deployments survive.
    // Suspend auto-deployment inside this transaction to publish only the final definition.
    let stages = if let Some(api) = api_id {
        resources(db, api, "stages")?
    } else {
        Vec::new()
    };
    if let Some(api) = api_id {
        for (id, stage) in &stages {
            if stage["autoDeploy"] == true {
                let mut stage = stage.clone();
                stage["autoDeploy"] = json!(false);
                save(db, api, "stages", id, &stage)?;
            }
        }
        db.execute(
            "DELETE FROM apigateway_resources WHERE api=?1 AND kind IN ('routes','integrations','authorizers')",
            [api],
        )?;
    } else {
        api_input["protocolType"] = json!("HTTP");
    }
    let path = api_id
        .map(|id| format!("/v2/apis/{id}"))
        .unwrap_or_else(|| "/v2/apis".into());
    let (_, created) = control::dispatch(
        db,
        ctx,
        if api_id.is_some() {
            &Method::PATCH
        } else {
            &Method::POST
        },
        &path.parse().expect("API path"),
        &api_input,
        zones,
    )?;
    let api_id = required(&created, "apiId")?;
    let mut authorizer_ids = BTreeMap::new();
    for (name, configuration) in authorizers {
        let (_, created) = control::dispatch(
            db,
            ctx,
            &Method::POST,
            &format!("/v2/apis/{api_id}/authorizers")
                .parse()
                .expect("authorizer path"),
            &configuration,
            zones,
        )?;
        authorizer_ids.insert(name, created["authorizerId"].clone());
    }
    let mut shared = BTreeMap::<String, String>::new();
    for (mut route, integration) in imported {
        if let Some(name) = route["authorizerId"].as_str() {
            route["authorizerId"] = authorizer_ids[name].clone();
        }
        if let Some((reference, integration)) = integration {
            let id = if let Some(id) = reference.as_ref().and_then(|key| shared.get(key)) {
                id.clone()
            } else {
                let (_, result) = control::dispatch(
                    db,
                    ctx,
                    &Method::POST,
                    &format!("/v2/apis/{api_id}/integrations")
                        .parse()
                        .expect("integration path"),
                    &integration,
                    zones,
                )?;
                let id = required(&result, "integrationId")?.to_owned();
                if let Some(reference) = reference {
                    shared.insert(reference, id.clone());
                }
                id
            };
            route["target"] = json!(format!("integrations/{id}"));
        }
        control::dispatch(
            db,
            ctx,
            &Method::POST,
            &format!("/v2/apis/{api_id}/routes")
                .parse()
                .expect("route path"),
            &route,
            zones,
        )?;
    }
    for (id, stage) in stages {
        save(db, api_id, "stages", &id, &stage)?;
    }
    control::auto_deploy(db, api_id)?;
    let mut output = api(db, ctx, api_id)?;
    output["apiEndpoint"] = created["apiEndpoint"].clone();
    if !warnings.is_empty() {
        output["warnings"] = json!(warnings);
    }
    Ok((StatusCode::CREATED, output))
}
fn resolve<'a>(document: &'a Value, mut value: &'a Value) -> Result<&'a Value, Error> {
    let mut seen = BTreeSet::new();
    while let Some(reference) = value.get("$ref") {
        let reference = reference
            .as_str()
            .ok_or_else(|| invalid("Invalid OpenAPI reference"))?;
        if !seen.insert(reference) || seen.len() > 64 {
            return Err(invalid("Cyclic OpenAPI reference"));
        }
        let pointer = reference
            .strip_prefix('#')
            .ok_or_else(|| Error::unsupported("External OpenAPI references"))?;
        let pointer = percent_encoding::percent_decode_str(pointer)
            .decode_utf8()
            .map_err(|_| invalid("Invalid OpenAPI reference"))?;
        value = document
            .pointer(&pointer)
            .ok_or_else(|| invalid("Unresolved OpenAPI reference"))?;
    }
    Ok(value)
}
fn integration(document: &Value, value: &Value) -> Result<Value, Error> {
    let value = resolve(document, value)?;
    let mut result = json!({});
    for (key, value) in value
        .as_object()
        .ok_or_else(|| invalid("Invalid OpenAPI integration"))?
    {
        let field = match key.as_str() {
            "type" => "integrationType",
            "uri" => "integrationUri",
            "httpMethod" => "integrationMethod",
            "payloadFormatVersion"
            | "timeoutInMillis"
            | "connectionType"
            | "connectionId"
            | "tlsConfig"
            | "requestParameters"
            | "description" => key,
            _ => return Err(Error::unsupported(&format!("OpenAPI integration {key}"))),
        };
        result[field] = if ["type", "httpMethod", "connectionType"].contains(&key.as_str()) {
            json!(
                value
                    .as_str()
                    .ok_or_else(|| invalid("Invalid integration field"))?
                    .to_ascii_uppercase()
            )
        } else {
            value.clone()
        };
    }
    if result.get("payloadFormatVersion").is_none() {
        result["payloadFormatVersion"] = json!("1.0");
    }
    validation::validate("integrations", &result)?;
    Ok(result)
}
fn basepath(document: &Value, mode: &str) -> Result<String, Error> {
    if mode == "ignore" {
        return Ok(String::new());
    }
    let Some(server) = document["servers"].as_array().and_then(|v| v.first()) else {
        return Ok(String::new());
    };
    let mut raw = required(server, "url")?.to_owned();
    if let Some(variables) = server["variables"].as_object() {
        for (key, value) in variables {
            raw = raw.replace(&format!("{{{key}}}"), required(value, "default")?);
        }
    }
    if raw.contains(['{', '}']) {
        return Err(invalid("Unresolved OpenAPI server variable"));
    }
    let path = if raw.starts_with('/') {
        raw
    } else {
        url::Url::parse(&raw)
            .map_err(|_| invalid("Invalid OpenAPI server"))?
            .path()
            .to_owned()
    };
    let mut segments = path.split('/').filter(|v| !v.is_empty());
    if mode == "split" {
        segments.next();
    }
    let path = segments.collect::<Vec<_>>().join("/");
    Ok(if path.is_empty() {
        String::new()
    } else {
        format!("/{path}")
    })
}

fn security(document: &Value, operation: &Value) -> Result<Option<(String, Value, Value)>, Error> {
    let Some(security) = operation
        .get("security")
        .or_else(|| document.get("security"))
    else {
        return Ok(None);
    };
    let security = security
        .as_array()
        .ok_or_else(|| invalid("security must be an array"))?;
    if security.is_empty() {
        return Ok(None);
    }
    if security.len() != 1 {
        return Err(Error::unsupported("Multiple OpenAPI security alternatives"));
    }
    let security = security[0]
        .as_object()
        .ok_or_else(|| invalid("Invalid security requirement"))?;
    if security.is_empty() {
        return Ok(None);
    }
    if security.len() != 1 {
        return Err(Error::unsupported("Multiple authorizers on one route"));
    }
    let (name, scopes) = security.iter().next().expect("one requirement");
    let scheme = document["components"]["securitySchemes"]
        .get(name)
        .ok_or_else(|| invalid("Missing OpenAPI security scheme"))?;
    let scheme = resolve(document, scheme)?;
    if !matches!(scheme["type"].as_str(), Some("oauth2" | "http" | "apiKey")) {
        return Err(Error::unsupported("OpenAPI security scheme type"));
    }
    let extension = scheme
        .get("x-amazon-apigateway-authorizer")
        .ok_or_else(|| Error::unsupported("OpenAPI security scheme without an authorizer"))?;
    let kind = required(extension, "type")?.to_ascii_lowercase();
    if kind != "jwt" && kind != "request" {
        return Err(Error::unsupported("OpenAPI authorizer type"));
    }
    let mut configuration =
        json!({"name":name,"authorizerType":if kind == "jwt" { "JWT" } else { "REQUEST" }});
    for (key, value) in extension
        .as_object()
        .ok_or_else(|| invalid("Invalid OpenAPI authorizer"))?
    {
        if key == "type" {
            continue;
        }
        if key == "identitySource" {
            let source = value
                .as_str()
                .ok_or_else(|| invalid("Invalid identity source"))?;
            configuration[key] = json!(if source.is_empty() {
                Vec::new()
            } else {
                source.split(',').map(str::trim).collect::<Vec<_>>()
            });
        } else if [
            "jwtConfiguration",
            "authorizerUri",
            "authorizerPayloadFormatVersion",
            "authorizerResultTtlInSeconds",
            "enableSimpleResponses",
        ]
        .contains(&key.as_str())
        {
            configuration[key] = value.clone();
        } else {
            return Err(Error::unsupported(&format!("OpenAPI authorizer {key}")));
        }
    }
    validation::validate("authorizers", &configuration)?;
    Ok(Some((name.clone(), configuration, scopes.clone())))
}
