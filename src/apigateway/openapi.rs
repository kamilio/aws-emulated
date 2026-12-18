mod authorizers;
mod export;
mod models;
use super::*;
pub(super) use export::export;
use std::collections::{BTreeMap, BTreeSet};

pub(super) fn is_import(method: &Method, uri: &Uri) -> bool {
    (*method == Method::POST
        && uri.path() == "/restapis"
        && url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
            .any(|(k, v)| k == "mode" && v == "import"))
        || (*method == Method::PUT
            && uri.path().starts_with("/restapis/")
            && uri.path().trim_matches('/').split('/').count() == 2)
}

pub(super) fn import(
    db: &Connection,
    ctx: &Context,
    method: &Method,
    uri: &Uri,
    document: &Value,
) -> Result<(StatusCode, Value), Error> {
    if document["swagger"] != "2.0"
        && !document["openapi"]
            .as_str()
            .is_some_and(|s| s.starts_with("3.0."))
    {
        return Err(invalid("Expected Swagger 2.0 or OpenAPI 3.0"));
    }
    let query = url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
        .collect::<BTreeMap<_, _>>();
    let creating = *method == Method::POST;
    let mode = query.get("mode").map(|v| v.as_ref()).unwrap_or("merge");
    if !creating && !["merge", "overwrite"].contains(&mode) {
        return Err(invalid("mode must be merge or overwrite"));
    }
    let fail = match query
        .get("failonwarnings")
        .map(|v| v.as_ref())
        .unwrap_or("false")
    {
        "true" => true,
        "false" => false,
        _ => return Err(invalid("Invalid failonwarnings")),
    };
    let prefix = basepath(
        document,
        query
            .get("basepath")
            .map(|v| v.as_ref())
            .unwrap_or("ignore"),
    )?;
    let mut warnings = Vec::new();
    if document.get("security").is_some_and(|value| !value.is_array()) {
        warnings.push("Ignoring security: expected an array".to_owned());
    }
    extensions(
        document,
        &[
            "x-amazon-apigateway-importexport-version",
            "x-amazon-apigateway-binary-media-types",
            "x-amazon-apigateway-endpoint-configuration",
            "x-amazon-apigateway-api-key-source",
            "x-amazon-apigateway-policy",
            "x-amazon-apigateway-minimum-compression-size",
            "x-amazon-apigateway-documentation",
            "x-amazon-apigateway-request-validators",
            "x-amazon-apigateway-request-validator",
        ],
    )?;

    let info = document
        .get("info")
        .ok_or_else(|| invalid("info is required"))?;
    let title = required(info, "title")?;
    required(info, "version")?;
    let settings = settings(document)?;
    let mut definition = if creating {
        let mut input = settings.clone();
        input["name"] = json!(title);
        if let Some(endpoint) = query.get("endpointConfigurationTypes") {
            input["endpointConfiguration"] = json!({"types":[endpoint]});
        }
        control::dispatch(
            db,
            ctx,
            &Method::POST,
            &Uri::from_static("/restapis"),
            &input,
        )?
        .1
    } else {
        api(
            db,
            ctx,
            &decode(
                uri.path()
                    .trim_matches('/')
                    .split('/')
                    .nth(1)
                    .ok_or_else(missing)?,
            )?,
        )?
    };
    let aid = required(&definition, "id")?.to_owned();
    if mode == "overwrite" {
        for key in ["description", "version", "policy", "minimumCompressionSize"] {
            definition.as_object_mut().expect("API").remove(key);
        }
        definition["binaryMediaTypes"] = json!([]);
        definition["apiKeySource"] = json!("HEADER");
        definition["disableExecuteApiEndpoint"] = json!(false);
    }
    definition["name"] = json!(title);
    for key in ["description", "version"] {
        if let Some(value) = info.get(key) {
            definition[key] = value.clone();
        }
    }
    for (key, value) in settings.as_object().expect("settings") {
        if key == "minimumCompressionSize" && value.is_null() {
            definition.as_object_mut().expect("API").remove(key);
        } else {
            definition[key] = value.clone();
        }
    }
    validation::api(&definition)?;
    let paths = document["paths"]
        .as_object()
        .ok_or_else(|| invalid("paths must be an object"))?;
    let mut desired = BTreeMap::new();
    let mut retained = BTreeSet::from(["/".to_owned()]);
    for (path, item) in paths {
        if !path.starts_with('/') || path != "/" && path.ends_with('/') || path.contains("//") {
            return Err(invalid("Invalid OpenAPI path"));
        }
        let path = if path == "/" && !prefix.is_empty() {
            prefix.clone()
        } else {
            format!("{prefix}{path}")
        };
        let mut parent = String::new();
        for part in path.split('/').filter(|v| !v.is_empty()) {
            parent.push('/');
            parent.push_str(part);
            retained.insert(parent.clone());
        }
        desired.insert(path, resolve(document, item)?);
    }
    // Keep IDs for retained resources. Stages and immutable deployment rows are never replaced.
    if mode == "overwrite" {
        for mut node in resources(db, &aid, "resources")? {
            let rid = required(&node, "id")?.to_owned();
            if retained.contains(required(&node, "path")?) {
                node["resourceMethods"] = json!({});
                save(db, &aid, "resources", &rid, &node)?;
            } else {
                delete(db, &aid, "resources", &rid)?;
            }
        }
    }
    let mut nodes = resources(db, &aid, "resources")?
        .into_iter()
        .map(|v| {
            Ok((
                required(&v, "path")?.to_owned(),
                required(&v, "id")?.to_owned(),
            ))
        })
        .collect::<Result<BTreeMap<_, _>, Error>>()?;
    let mut used_authorizers = BTreeSet::new();
    let (mut used_models, used_validators) = models::definitions(db, ctx, &aid, document)?;
    for (path, item) in desired {
        let mut parent = nodes["/"].clone();
        let mut current = String::new();
        for part in path.split('/').filter(|v| !v.is_empty()) {
            current.push('/');
            current.push_str(part);
            parent = if let Some(id) = nodes.get(&current) {
                id.clone()
            } else {
                let node = call(
                    db,
                    ctx,
                    &Method::POST,
                    &format!("/restapis/{aid}/resources/{parent}"),
                    &json!({"pathPart":part}),
                )?;
                let id = required(&node, "id")?.to_owned();
                nodes.insert(current.clone(), id.clone());
                id
            };
        }
        let object = item
            .as_object()
            .ok_or_else(|| invalid("Path item must be an object"))?;
        extensions(item, &["x-amazon-apigateway-any-method"])?;
        for (key, operation) in object {
            if ["parameters", "summary", "description", "$ref"].contains(&key.as_str()) {
                continue;
            }
            let verb = if key == "x-amazon-apigateway-any-method" {
                "ANY".to_owned()
            } else {
                key.to_ascii_uppercase()
            };
            if validation::verb(&verb).is_err() {
                warnings.push(format!("Ignoring unsupported path field {key} at {path}"));
                continue;
            }
            let operation = resolve(document, operation)?;
            if !operation.is_object() {
                return Err(invalid("Operation must be an object"));
            }
            extensions(
                operation,
                &[
                    "x-amazon-apigateway-integration",
                    "x-amazon-apigateway-auth",
                    "x-amazon-apigateway-request-validator",
                ],
            )?;
            if operation
                .get("x-amazon-apigateway-auth")
                .is_some_and(|v| v["type"] != "NONE")
            {
                return Err(Error::unsupported("REST OpenAPI authorization"));
            }
            let mut request =
                json!({"authorizationType":"NONE","apiKeyRequired":false,"requestParameters":{}});
            if operation.get("security").is_some_and(|value| !value.is_array()) {
                warnings.push(format!("Ignoring security for '{verb} {path}': expected an array"));
            }
            authorizers::assign(
                db,
                &aid,
                document,
                operation,
                &mut request,
                &mut used_authorizers,
            )?;
            models::assign_validator(db, &aid, document, operation, &mut request)?;
            if let Some(name) = operation.get("operationId") {
                request["operationName"] = name.clone();
            }
            let mut parameters = BTreeMap::new();
            for owner in [item, operation] {
                if let Some(list) = owner.get("parameters") {
                    for parameter in list
                        .as_array()
                        .ok_or_else(|| invalid("parameters must be an array"))?
                    {
                        let parameter = resolve(document, parameter)?;
                        parameters.insert(
                            (required(parameter, "in")?, required(parameter, "name")?),
                            parameter,
                        );
                    }
                }
            }
            for ((location, name), parameter) in parameters {
                let kind = match location {
                    "path" => "path",
                    "query" => "querystring",
                    "header" => "header",
                    "body" => {
                        let schema = parameter
                            .get("schema")
                            .ok_or_else(|| invalid("Missing body schema"))?;
                        models::swagger_body(
                            db,
                            &aid,
                            document,
                            operation,
                            schema,
                            &format!("{path}:{verb}:request"),
                            &mut used_models,
                            "requestModels",
                            &mut request,
                        )?;
                        continue;
                    }
                    _ => {
                        return Err(Error::unsupported(&format!(
                            "OpenAPI parameter location {location}"
                        )));
                    }
                };
                let required = parameter.get("required").cloned().unwrap_or(json!(false));
                if !required.is_boolean() || location == "path" && required != true {
                    return Err(invalid("Invalid parameter required flag"));
                }
                request["requestParameters"][format!("method.request.{kind}.{name}")] = required;
            }
            models::body(
                db,
                &aid,
                document,
                operation,
                &format!("{path}:{verb}:request"),
                &mut used_models,
                &mut request,
            )?;
            let target = format!("/restapis/{aid}/resources/{parent}/methods/{verb}");
            if resource(db, &aid, "resources", &parent)?["resourceMethods"]
                .get(&verb)
                .is_some()
            {
                call(db, ctx, &Method::DELETE, &target, &json!({}))?;
            }
            call(db, ctx, &Method::PUT, &target, &request)?;
            let integration = operation.get("x-amazon-apigateway-integration")
                .map(|value| resolve(document, value)).transpose()?;
            let integration = match integration {
                Some(value) if value["type"].as_str().is_some_and(|kind| {
                    !["HTTP", "HTTP_PROXY", "AWS", "AWS_PROXY", "MOCK"].iter()
                        .any(|known| kind.eq_ignore_ascii_case(known))
                }) => {
                    warnings.push(format!("Unknown integration type '{}' for '{verb} {path}'. Ignoring.",
                        value["type"].as_str().expect("integration type")));
                    None
                }
                other => other,
            };
            if let Some(value) = integration {
                let mut integration = value.clone();
                let fields = integration
                    .as_object_mut()
                    .ok_or_else(|| invalid("Invalid integration"))?;
                for key in fields.keys() {
                    if ![
                        "type",
                        "httpMethod",
                        "uri",
                        "connectionType",
                        "connectionId",
                        "integrationTarget",
                        "passthroughBehavior",
                        "timeoutInMillis",
                        "cacheNamespace",
                        "cacheKeyParameters",
                        "requestParameters",
                        "requestTemplates",
                        "credentials",
                        "contentHandling",
                        "tlsConfig",
                        "responses",
                    ]
                    .contains(&key.as_str())
                    {
                        return Err(Error::unsupported(&format!("OpenAPI integration {key}")));
                    }
                }
                let responses = fields.remove("responses");
                for key in [
                    "type",
                    "httpMethod",
                    "connectionType",
                    "passthroughBehavior",
                ] {
                    if let Some(value) = integration.get_mut(key) {
                        *value = json!(
                            value
                                .as_str()
                                .ok_or_else(|| invalid("Invalid integration field"))?
                                .to_ascii_uppercase()
                        );
                    }
                }
                call(
                    db,
                    ctx,
                    &Method::PUT,
                    &format!("{target}/integration"),
                    &integration,
                )?;
                if let Some(responses) = responses {
                    let mut codes = BTreeSet::new();
                    for (pattern, response) in responses
                        .as_object()
                        .ok_or_else(|| invalid("Invalid integration responses"))?
                    {
                        let mut response = response.clone();
                        let code = required(&response, "statusCode")?.to_owned();
                        if !codes.insert(code.clone()) {
                            return Err(invalid(
                                "Multiple integration responses target the same status",
                            ));
                        }
                        if pattern != "default" {
                            response["selectionPattern"] = json!(pattern);
                        }
                        call(
                            db,
                            ctx,
                            &Method::PUT,
                            &format!("{target}/integration/responses/{code}"),
                            &response,
                        )?;
                    }
                }
            }
            if let Some(responses) = operation.get("responses") {
                for (code, response) in responses
                    .as_object()
                    .ok_or_else(|| invalid("Invalid responses"))?
                {
                    if code == "default" {
                        continue;
                    }
                    let response = resolve(document, response)?;

                    let mut fields = json!({"responseParameters":{}});
                    if let Some(schema) = response.get("schema") {
                        models::swagger_body(
                            db,
                            &aid,
                            document,
                            operation,
                            schema,
                            &format!("{path}:{verb}:response:{code}"),
                            &mut used_models,
                            "responseModels",
                            &mut fields,
                        )?;
                    }
                    if let Some(content) = response.get("content") {
                        for (media, value) in content
                            .as_object()
                            .ok_or_else(|| invalid("Invalid response content"))?
                        {
                            if let Some(schema) = value.get("schema") {
                                if fields.get("responseModels").is_none() {
                                    fields["responseModels"] = json!({});
                                }
                                fields["responseModels"][media] = models::mapping(
                                    db,
                                    &aid,
                                    schema,
                                    &format!("{path}:{verb}:response:{code}:{media}"),
                                    &mut used_models,
                                )?;
                            }
                        }
                    }
                    if let Some(headers) = response.get("headers") {
                        for (name, _) in headers
                            .as_object()
                            .ok_or_else(|| invalid("Invalid response headers"))?
                        {
                            fields["responseParameters"]
                                [format!("method.response.header.{name}")] = json!(false);
                        }
                    }
                    call(
                        db,
                        ctx,
                        &Method::PUT,
                        &format!("{target}/responses/{code}"),
                        &fields,
                    )?;
                }
            }
        }
    }
    if mode == "overwrite" {
        for authorizer in resources(db, &aid, "authorizers")? {
            let id = required(&authorizer, "id")?;
            if !used_authorizers.contains(id) {
                delete(db, &aid, "authorizers", id)?;
            }
        }
    }
    if mode == "overwrite" {
        for model in resources(db, &aid, "models")? {
            let name = required(&model, "name")?;
            if !used_models.contains(name) && !["Empty", "Error"].contains(&name) {
                delete(db, &aid, "models", name)?;
            }
        }
        for validator in resources(db, &aid, "requestvalidators")? {
            let id = required(&validator, "id")?;
            if !used_validators.contains(id) {
                delete(db, &aid, "requestvalidators", id)?;
            }
        }
    }
    for node in resources(db, &aid, "resources")? {
        for method in node["resourceMethods"]
            .as_object()
            .into_iter()
            .flat_map(|v| v.values())
        {
            crate::apigateway::authorizers::method(db, &aid, method)?;
        }
    }
    if document.get("x-amazon-apigateway-documentation").is_some()
        && query.get("ignore").is_none_or(|value| value != "documentation")
    {
        let result = documentation::import(db, &aid, document, mode == "overwrite", fail)?;
        for warning in result["warnings"].as_array().into_iter().flatten() {
            warnings.push(warning.as_str().expect("warning").to_owned());
        }
    }
    warnings.sort();
    warnings.dedup();
    if fail && !warnings.is_empty() {
        return Err(invalid(warnings.join("; ")));
    }
    definition.as_object_mut().expect("API").remove("warnings");
    if !warnings.is_empty() {
        definition["warnings"] = json!(warnings);
    }
    save_api(db, &aid, &definition)?;
    Ok((
        if creating {
            StatusCode::CREATED
        } else {
            StatusCode::OK
        },
        definition,
    ))
}
fn call(
    db: &Connection,
    ctx: &Context,
    method: &Method,
    path: &str,
    input: &Value,
) -> Result<Value, Error> {
    let uri = path
        .parse::<Uri>()
        .map_err(|_| invalid("Invalid API path"))?;
    Ok(control::dispatch(db, ctx, method, &uri, input)?.1)
}
fn extensions(value: &Value, allowed: &[&str]) -> Result<(), Error> {
    for key in value
        .as_object()
        .ok_or_else(|| invalid("Expected an object"))?
        .keys()
    {
        if key.starts_with("x-amazon-apigateway-") && !allowed.contains(&key.as_str()) {
            return Err(Error::unsupported(key));
        }
    }
    Ok(())
}
fn settings(document: &Value) -> Result<Value, Error> {
    let mut settings = json!({});
    for (extension, field) in [
        ("binary-media-types", "binaryMediaTypes"),
        ("api-key-source", "apiKeySource"),
        ("minimum-compression-size", "minimumCompressionSize"),
    ] {
        if let Some(v) = document.get(format!("x-amazon-apigateway-{extension}")) {
            settings[field] = v.clone();
        }
    }
    if let Some(policy) = document.get("x-amazon-apigateway-policy") {
        settings["policy"] = json!(policy.to_string());
    }
    if let Some(config) = document.get("x-amazon-apigateway-endpoint-configuration") {
        for (key, value) in config
            .as_object()
            .ok_or_else(|| invalid("Invalid endpoint configuration"))?
        {
            if key != "disableExecuteApiEndpoint" {
                return Err(Error::unsupported(&format!("OpenAPI endpoint {key}")));
            }
            settings[key] = value.clone();
        }
    }
    Ok(settings)
}
pub(super) fn resolve<'a>(document: &'a Value, mut value: &'a Value) -> Result<&'a Value, Error> {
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
        value = document
            .pointer(&decode(pointer)?)
            .ok_or_else(|| invalid("Unresolved OpenAPI reference"))?;
    }
    Ok(value)
}
fn basepath(document: &Value, mode: &str) -> Result<String, Error> {
    if !["ignore", "prepend", "split"].contains(&mode) {
        return Err(invalid("Invalid basepath mode"));
    }
    if mode == "ignore" {
        return Ok(String::new());
    }
    let path = if document["swagger"] == "2.0" {
        document["basePath"].as_str().unwrap_or("/").to_owned()
    } else if let Some(servers) = document.get("servers") {
        let servers = servers
            .as_array()
            .ok_or_else(|| invalid("Invalid servers"))?;
        if let Some(variable) = servers.iter().find_map(|s| s["variables"].get("basePath")) {
            required(variable, "default")?.to_owned()
        } else if let Some(server) = servers.first() {
            let mut url = required(server, "url")?.to_owned();
            if let Some(variables) = server.get("variables") {
                for (key, value) in variables
                    .as_object()
                    .ok_or_else(|| invalid("Invalid server variables"))?
                {
                    url = url.replace(&format!("{{{key}}}"), required(value, "default")?);
                }
            }
            if url.contains(['{', '}']) {
                return Err(invalid("Unresolved server variable"));
            }
            if url.starts_with('/') {
                url
            } else {
                url::Url::parse(&url)
                    .map_err(|_| invalid("Invalid server URL"))?
                    .path()
                    .to_owned()
            }
        } else {
            String::new()
        }
    } else {
        String::new()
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
