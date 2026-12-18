use super::*;

pub(crate) fn dispatch(
    db: &Connection,
    ctx: &Context,
    method: &Method,
    uri: &Uri,
    input: &Value,
) -> Result<(StatusCode, Value), Error> {
    let parts = uri
        .path()
        .trim_matches('/')
        .split('/')
        .map(decode)
        .collect::<Result<Vec<_>, _>>()?;
    let p = parts.iter().map(String::as_str).collect::<Vec<_>>();
    if p.first() == Some(&"vpclinks") {
        return vpc_links::control(db, ctx, method, uri, &p, input);
    }
    if p.first() == Some(&"domainnames") {
        return if p.get(2) == Some(&"basepathmappings") {
            mappings::control(db, ctx, method, uri, &p, input)
        } else {
            domains::control(db, ctx, method, uri, &p, input)
        };
    }
    if p == ["account"] {
        return account(db, ctx, method, input);
    }
    if p.first() == Some(&"sdktypes") && *method == Method::GET {
        return sdk_types::control(ctx, uri, &p);
    }
    if uri.path().starts_with("/tags/") {
        return tags(db, ctx, method, uri, input);
    }
    if matches!(p.first(), Some(&"apikeys" | &"usageplans")) {
        return usage::dispatch(db, ctx, method, uri, &p, input);
    }
    if p == ["restapis"] {
        return match *method {
            Method::POST => {
                if input.get("cloneFrom").is_some() {
                    return Err(Error::unsupported("REST API cloning"));
                }
                let aid = id();
                let root = id();
                let mut value = input.clone();
                let obj = value.as_object_mut().expect("input");
                if obj
                    .get("minimumCompressionSize")
                    .is_some_and(Value::is_null)
                {
                    obj.remove("minimumCompressionSize");
                }
                for (k, v) in [
                    ("apiKeySource", json!("HEADER")),
                    ("binaryMediaTypes", json!([])),
                    ("tags", json!({})),
                    ("disableExecuteApiEndpoint", json!(false)),
                    ("endpointConfiguration", json!({"types":["EDGE"]})),
                ] {
                    obj.entry(k).or_insert(v);
                }
                value["id"] = json!(aid);
                value["createdDate"] = now();
                value["rootResourceId"] = json!(root);
                value["apiStatus"] = json!("AVAILABLE");
                validation::api(&value)?;
                db.execute(
                    "INSERT INTO rest_gateway_apis(id,account,region,document) VALUES(?1,?2,?3,?4)",
                    params![aid, ctx.account, ctx.region, value.to_string()],
                )?;
                save(
                    db,
                    &aid,
                    "resources",
                    &root,
                    &json!({"id":root,"path":"/","resourceMethods":{}}),
                )?;
                models::defaults(db, &aid)?;
                Ok((StatusCode::CREATED, value))
            }
            Method::GET => {
                let mut stmt=db.prepare("SELECT document FROM rest_gateway_apis WHERE account=?1 AND region=?2 ORDER BY id")?;
                let rows = stmt
                    .query_map(params![ctx.account, ctx.region], |r| r.get::<_, String>(0))?
                    .collect::<Result<Vec<_>, _>>()?;
                let values = rows
                    .into_iter()
                    .map(|s| serde_json::from_str(&s).map_err(Error::from))
                    .collect::<Result<Vec<_>, _>>()?;
                Ok((StatusCode::OK, page(ctx, uri, values)?))
            }
            _ => Err(Error::unsupported("REST API operation")),
        };
    }
    if p.first() != Some(&"restapis") { return Err(Error::unsupported("REST API resource path")); }
    let aid = *p.get(1).ok_or_else(missing)?;
    let mut definition = api(db, ctx, aid)?;
    if p.len() == 2 {
        return match *method {
            Method::GET => Ok((StatusCode::OK, definition)),
            Method::DELETE => {
                usage::remove_stage(db, ctx, aid, None)?;
                db.execute("DELETE FROM rest_gateway_apis WHERE id=?1", [aid])?;
                Ok((StatusCode::ACCEPTED, json!({})))
            }
            Method::PATCH => {
                validation::patch(
                    &mut definition,
                    input,
                    &[
                        "name",
                        "description",
                        "version",
                        "apiKeySource",
                        "disableExecuteApiEndpoint",
                        "policy",
                        "minimumCompressionSize",
                        "binaryMediaTypes",
                    ],
                )?;
                validation::api(&definition)?;
                save_api(db, aid, &definition)?;
                Ok((StatusCode::OK, definition))
            }
            _ => Err(Error::unsupported("REST API operation")),
        };
    }
    match p[2] {
        "documentation" => match p.get(3).copied() {
            Some("parts") => documentation::parts(db, ctx, aid, method, uri, &p, input),
            Some("versions") => versions::control(db, ctx, aid, method, uri, &p, input),
            _ => Err(missing()),
        },
        "gatewayresponses" => responses::control(db, ctx, aid, method, uri, &p, input),
        "models" | "requestvalidators" => models::control(db, ctx, aid, method, uri, &p, input),
        "authorizers" => authorizers::control(db, ctx, aid, method, uri, &p, input),
        "resources" => resource_control(db, ctx, aid, method, uri, &p, input),
        "deployments" => deployment_control(db, ctx, aid, method, uri, &p, input, &definition),
        "stages" => stage_control(db, ctx, aid, method, uri, &p, input),
        _ => Err(Error::unsupported(&format!("REST API {}", p[2]))),
    }
}
fn resource_path_part(part: &str) -> Result<(), Error> {
    let variable = part.strip_prefix('{').and_then(|v| v.strip_suffix('}'));
    let text = variable
        .map(|v| v.strip_suffix('+').unwrap_or(v))
        .unwrap_or(part);
    if text.is_empty()
        || part == "."
        || part == ".."
        || !text
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "_-.:".contains(c))
    {
        return Err(invalid("Invalid resource path part"));
    }
    Ok(())
}

fn resource_control(
    db: &Connection,
    ctx: &Context,
    aid: &str,
    method: &Method,
    uri: &Uri,
    p: &[&str],
    input: &Value,
) -> Result<(StatusCode, Value), Error> {
    if p.len() == 3 && *method == Method::GET {
        return Ok((
            StatusCode::OK,
            page(ctx, uri, resources(db, aid, "resources")?)?,
        ));
    }
    let rid = *p.get(3).ok_or_else(missing)?;
    let mut node = resource(db, aid, "resources", rid)?;
    if p.len() == 4 {
        return match *method {
            Method::GET => Ok((StatusCode::OK, node)),
            Method::POST => {
                let part = required(input, "pathPart")?;
                resource_path_part(part)?;
                let variable = part.starts_with('{');
                if node["pathPart"].as_str().is_some_and(|v| v.ends_with("+}")) {
                    return Err(invalid("A greedy resource cannot have children"));
                }
                for sibling in resources(db, aid, "resources")? {
                    if sibling["parentId"] == rid
                        && (sibling["pathPart"] == part
                            || variable
                                && sibling["pathPart"]
                                    .as_str()
                                    .is_some_and(|v| v.starts_with('{')))
                    {
                        return Err(conflict("A matching resource already exists"));
                    }
                }
                let nid = id();
                let path = format!(
                    "{}/{}",
                    required(&node, "path")?.trim_end_matches('/'),
                    part
                );
                let value = json!({"id":nid,"parentId":rid,"pathPart":part,"path":path,"resourceMethods":{}});
                save(db, aid, "resources", &nid, &value)?;
                Ok((StatusCode::CREATED, value))
            }
            Method::PATCH => {
                let operations = input.get("patchOperations").map_or(Ok(&[][..]), |value| {
                    value
                        .as_array()
                        .map(Vec::as_slice)
                        .ok_or_else(|| invalid("patchOperations must be an array"))
                })?;
                for operation in operations {
                    if node["path"] == "/" {
                        return Err(invalid("Cannot update the root resource"));
                    }
                    let field = match required(operation, "path")? {
                        "/parentId" => "parentId",
                        "/pathPart" => "pathPart",
                        _ => return Err(invalid("Invalid resource patch path")),
                    };
                    if required(operation, "op")? != "replace" {
                        return Err(invalid("Only replace is supported for resources"));
                    }
                    let old_path = required(&node, "path")?.to_owned();
                    node[field] = json!(required(operation, "value")?);
                    let part = required(&node, "pathPart")?;
                    resource_path_part(part)?;
                    let parent = resource(db, aid, "resources", required(&node, "parentId")?)?;
                    let parent_path = required(&parent, "path")?;
                    if parent_path == old_path || parent_path.starts_with(&format!("{old_path}/")) {
                        return Err(invalid("A resource cannot be its own ancestor"));
                    }
                    if parent["pathPart"]
                        .as_str()
                        .is_some_and(|v| v.ends_with("+}"))
                    {
                        return Err(invalid("A greedy resource cannot have children"));
                    }
                    let nodes = resources(db, aid, "resources")?;
                    for sibling in &nodes {
                        if sibling["id"] != rid
                            && sibling["parentId"] == node["parentId"]
                            && (sibling["pathPart"] == part
                                || part.starts_with('{')
                                    && sibling["pathPart"]
                                        .as_str()
                                        .is_some_and(|v| v.starts_with('{')))
                        {
                            return Err(conflict("A matching resource already exists"));
                        }
                        if part.ends_with("+}") && sibling["parentId"] == rid {
                            return Err(invalid("A greedy resource cannot have children"));
                        }
                    }
                    let path = format!("{}/{}", parent_path.trim_end_matches('/'), part);
                    node["path"] = json!(path);
                    save(db, aid, "resources", rid, &node)?;
                    for mut child in nodes {
                        if let Some(suffix) = child["path"]
                            .as_str()
                            .and_then(|p| p.strip_prefix(&format!("{old_path}/")))
                        {
                            child["path"] = json!(format!("{path}/{suffix}"));
                            save(db, aid, "resources", required(&child, "id")?, &child)?;
                        }
                    }
                }
                Ok((StatusCode::OK, node))
            }
            Method::DELETE => {
                let path = required(&node, "path")?;
                if path == "/" {
                    return Err(invalid("Cannot delete the root resource"));
                }
                for child in resources(db, aid, "resources")? {
                    if child["path"] == path
                        || child["path"]
                            .as_str()
                            .is_some_and(|v| v.starts_with(&format!("{path}/")))
                    {
                        delete(db, aid, "resources", required(&child, "id")?)?;
                    }
                }
                Ok((StatusCode::ACCEPTED, json!({})))
            }
            _ => Err(Error::unsupported("Resource operation")),
        };
    }
    if p.get(4) != Some(&"methods") {
        return Err(missing());
    }
    let verb = *p.get(5).ok_or_else(missing)?;
    validation::verb(verb)?;
    let existing = node["resourceMethods"].get(verb).cloned();
    if p.len() == 6 {
        let output = match *method {
            Method::PUT => {
                if existing.is_some() {
                    return Err(conflict("Method already exists"));
                }
                let mut value = input.clone();
                value["httpMethod"] = json!(verb);
                value
                    .as_object_mut()
                    .expect("method")
                    .entry("apiKeyRequired")
                    .or_insert(json!(false));
                authorizers::method(db, aid, &value)?;
                node["resourceMethods"][verb] = value.clone();
                (StatusCode::CREATED, value)
            }
            Method::GET => return Ok((StatusCode::OK, existing.ok_or_else(missing)?)),
            Method::PATCH => {
                let mut value = existing.ok_or_else(missing)?;
                validation::patch(
                    &mut value,
                    input,
                    &[
                        "authorizationType",
                        "authorizerId",
                        "authorizationScopes",
                        "apiKeyRequired",
                        "operationName",
                        "requestParameters",
                        "requestModels",
                        "requestValidatorId",
                    ],
                )?;
                authorizers::method(db, aid, &value)?;
                node["resourceMethods"][verb] = value.clone();
                (StatusCode::OK, value)
            }
            Method::DELETE => {
                existing.ok_or_else(missing)?;
                node["resourceMethods"]
                    .as_object_mut()
                    .expect("methods")
                    .remove(verb);
                (StatusCode::NO_CONTENT, json!({}))
            }
            _ => return Err(Error::unsupported("Method operation")),
        };
        save(db, aid, "resources", rid, &node)?;
        return Ok(output);
    }
    let mut defined = existing.ok_or_else(missing)?;
    if p.get(6) == Some(&"integration") && p.len() == 7 {
        let output = match *method {
            Method::PUT => {
                let mut value = input.clone();
                let obj = value.as_object_mut().expect("integration");
                for (k, v) in [
                    ("connectionType", json!("INTERNET")),
                    ("passthroughBehavior", json!("WHEN_NO_MATCH")),
                    ("timeoutInMillis", json!(29000)),
                    ("cacheNamespace", json!(rid)),
                    ("cacheKeyParameters", json!([])),
                ] {
                    obj.entry(k).or_insert(v);
                }
                validation::integration(db, ctx, &value, &defined)?;
                defined["methodIntegration"] = value.clone();
                (StatusCode::CREATED, value)
            }
            Method::GET => {
                return Ok((
                    StatusCode::OK,
                    defined
                        .get("methodIntegration")
                        .cloned()
                        .ok_or_else(missing)?,
                ));
            }
            Method::PATCH => {
                let mut value = defined
                    .get("methodIntegration")
                    .cloned()
                    .ok_or_else(missing)?;
                validation::patch(
                    &mut value,
                    input,
                    &[
                        "type",
                        "httpMethod",
                        "uri",
                        "connectionType",
                        "connectionId",
                        "integrationTarget",
                        "passthroughBehavior",
                        "timeoutInMillis",
                        "requestParameters",
                        "requestTemplates",
                        "contentHandling",
                        "credentials",
                    ],
                )?;
                validation::integration(db, ctx, &value, &defined)?;
                defined["methodIntegration"] = value.clone();
                (StatusCode::OK, value)
            }
            Method::DELETE => {
                if defined
                    .as_object_mut()
                    .expect("method")
                    .remove("methodIntegration")
                    .is_none()
                {
                    return Err(missing());
                }
                (StatusCode::NO_CONTENT, json!({}))
            }
            _ => return Err(Error::unsupported("Integration operation")),
        };
        node["resourceMethods"][verb] = defined;
        save(db, aid, "resources", rid, &node)?;
        return Ok(output);
    }
    if p.get(6) == Some(&"integration") && p.get(7) == Some(&"responses") && p.len() == 9 {
        let code = p[8];
        let integration = defined.get_mut("methodIntegration").ok_or_else(missing)?;
        if !matches!(integration["type"].as_str(), Some("MOCK" | "HTTP" | "AWS")) {
            return Err(Error::unsupported("Proxy integration response mappings"));
        }
        let current = integration["integrationResponses"].get(code).cloned();
        let output = match *method {
            Method::PUT => {
                let mut value = input.clone();
                value["statusCode"] = json!(code);
                validation::integration_response(&value)?;
                if integration.get("integrationResponses").is_none() {
                    integration["integrationResponses"] = json!({});
                }
                integration["integrationResponses"][code] = value.clone();
                (StatusCode::CREATED, value)
            }
            Method::GET => return Ok((StatusCode::OK, current.ok_or_else(missing)?)),
            Method::PATCH => {
                let mut value = current.ok_or_else(missing)?;
                validation::patch(
                    &mut value,
                    input,
                    &[
                        "selectionPattern",
                        "responseTemplates",
                        "responseParameters",
                        "contentHandling",
                    ],
                )?;
                validation::integration_response(&value)?;
                integration["integrationResponses"][code] = value.clone();
                (StatusCode::OK, value)
            }
            Method::DELETE => {
                current.ok_or_else(missing)?;
                integration["integrationResponses"]
                    .as_object_mut()
                    .expect("responses")
                    .remove(code);
                (StatusCode::NO_CONTENT, json!({}))
            }
            _ => return Err(Error::unsupported("Integration response operation")),
        };
        node["resourceMethods"][verb] = defined;
        save(db, aid, "resources", rid, &node)?;
        return Ok(output);
    }
    if p.get(6) == Some(&"responses") && p.len() == 8 {
        let code = p[7];
        if code.len() != 3
            || code
                .parse::<u16>()
                .ok()
                .is_none_or(|c| !(100..=599).contains(&c))
        {
            return Err(invalid("Invalid response code"));
        }
        let current = defined["methodResponses"].get(code).cloned();
        let output = match *method {
            Method::PUT => {
                let mut value = input.clone();
                value["statusCode"] = json!(code);
                models::mappings(db, aid, value.get("responseModels"))?;
                if defined.get("methodResponses").is_none() {
                    defined["methodResponses"] = json!({});
                }
                defined["methodResponses"][code] = value.clone();
                (StatusCode::CREATED, value)
            }
            Method::GET => return Ok((StatusCode::OK, current.ok_or_else(missing)?)),
            Method::PATCH => {
                let mut value = current.ok_or_else(missing)?;
                validation::patch(&mut value, input, &["responseModels", "responseParameters"])?;
                models::mappings(db, aid, value.get("responseModels"))?;
                defined["methodResponses"][code] = value.clone();
                (StatusCode::OK, value)
            }
            Method::DELETE => {
                current.ok_or_else(missing)?;
                defined["methodResponses"]
                    .as_object_mut()
                    .expect("responses")
                    .remove(code);
                (StatusCode::NO_CONTENT, json!({}))
            }
            _ => return Err(Error::unsupported("Method response operation")),
        };
        node["resourceMethods"][verb] = defined;
        save(db, aid, "resources", rid, &node)?;
        return Ok(output);
    }
    Err(Error::unsupported("REST method operation"))
}
#[allow(clippy::too_many_arguments)]
fn deployment_control(
    db: &Connection,
    ctx: &Context,
    aid: &str,
    method: &Method,
    uri: &Uri,
    p: &[&str],
    input: &Value,
    definition: &Value,
) -> Result<(StatusCode, Value), Error> {
    if p.len() == 3 {
        return match *method {
            Method::GET => Ok((
                StatusCode::OK,
                page(ctx, uri, resources(db, aid, "deployments")?)?,
            )),
            Method::POST => {
                for key in ["canarySettings", "cacheClusterEnabled"] {
                    if input.get(key).is_some_and(|v| v != false) {
                        return Err(Error::unsupported(key));
                    }
                }
                let nodes = resources(db, aid, "resources")?;
                let mut summary = json!({});
                let mut count = 0;
                for node in &nodes {
                    for (verb, defined) in node["resourceMethods"].as_object().expect("methods") {
                        authorizers::method(db, aid, defined)?;
                        let integration = defined
                            .get("methodIntegration")
                            .ok_or_else(|| invalid("No integration defined for method"))?;
                        validation::integration(db, ctx, integration, defined)?;
                        if defined["authorizationType"] == "CUSTOM"
                            || integration["type"] == "AWS_PROXY"
                            || (integration["type"] == "AWS"
                                && integration["uri"].as_str().is_some_and(|uri| uri.split(':').nth(4) == Some("lambda")))
                        {
                            local_backend(db, aid, "lambda")?;
                        }
                        if integration["type"] == "AWS"
                            && let Some(uri) = integration["uri"].as_str()
                            && uri.split(':').nth(4) != Some("lambda")
                        {
                            let (_, service, _, _) = validation::aws_uri(uri)?;
                            local_backend(
                                db,
                                aid,
                                if service == "sync-states" { "states" } else { service },
                            )?;
                        }
                        let path = required(node, "path")?;
                        if summary.get(path).is_none() {
                            summary[path] = json!({});
                        }
                        summary[path][verb] = json!({"authorizationType":defined["authorizationType"],"apiKeyRequired":defined["apiKeyRequired"]});
                        count += 1;
                    }
                }
                if count == 0 {
                    return Err(invalid("The REST API does not contain any methods"));
                }
                let did = id();
                let doc = json!({"id":did,"createdDate":now(),"description":input["description"].as_str().unwrap_or_default(),"apiSummary":summary});
                save(db, aid, "deployments", &did, &doc)?;
                db.execute("UPDATE rest_gateway_resources SET snapshot=?3 WHERE api=?1 AND kind='deployments' AND id=?2",params![aid,did,json!({"api":definition,"resources":nodes,"authorizers":resources(db,aid,"authorizers")?,"models":resources(db,aid,"models")?,"requestValidators":resources(db,aid,"requestvalidators")?}).to_string()])?;
                if let Some(name) = input["stageName"].as_str().filter(|v| !v.is_empty()) {
                    let existing = resource(db, aid, "stages", name).ok();
                    let mut stage =
                        existing.unwrap_or_else(|| stage_document(name, &did, &json!({})));
                    stage["deploymentId"] = json!(did);
                    stage["lastUpdatedDate"] = now();
                    if let Some(description) = input.get("stageDescription") {
                        stage["description"] = description.clone();
                    }
                    if let Some(variables) = input.get("variables") {
                        stage["variables"] = variables.clone();
                    }
                    validation::stage(&stage)?;
                    save(db, aid, "stages", name, &stage)?;
                    publish_endpoint(db, aid)?;
                }
                Ok((StatusCode::CREATED, doc))
            }
            _ => Err(Error::unsupported("Deployment operation")),
        };
    }
    if p.len() != 4 {
        return Err(missing());
    }
    let did = p[3];
    let mut doc = resource(db, aid, "deployments", did)?;
    match *method {
        Method::GET => Ok((StatusCode::OK, doc)),
        Method::PATCH => {
            validation::patch(&mut doc, input, &["description"])?;
            save(db, aid, "deployments", did, &doc)?;
            Ok((StatusCode::OK, doc))
        }
        Method::DELETE => {
            if resources(db, aid, "stages")?
                .iter()
                .any(|s| s["deploymentId"] == did)
            {
                return Err(invalid(
                    "Active stages pointing to this deployment must be moved or deleted",
                ));
            }
            delete(db, aid, "deployments", did)?;
            Ok((StatusCode::ACCEPTED, json!({})))
        }
        _ => Err(Error::unsupported("Deployment operation")),
    }
}
fn stage_document(name: &str, deployment: &str, input: &Value) -> Value {
    let mut value = input.clone();
    let object = value.as_object_mut().expect("stage");
    for (key, value) in [
        ("variables", json!({})),
        ("tags", json!({})),
        ("cacheClusterEnabled", json!(false)),
        ("cacheClusterSize", json!("0.5")),
        ("tracingEnabled", json!(false)),
        ("methodSettings", json!({})),
    ] {
        object.entry(key).or_insert(value);
    }
    value["stageName"] = json!(name);
    value["deploymentId"] = json!(deployment);
    value["cacheClusterStatus"] = json!("NOT_AVAILABLE");
    value["createdDate"] = now();
    value["lastUpdatedDate"] = now();
    value
}
fn stage_control(
    db: &Connection,
    ctx: &Context,
    aid: &str,
    method: &Method,
    uri: &Uri,
    p: &[&str],
    input: &Value,
) -> Result<(StatusCode, Value), Error> {
    if p.len() == 3 {
        return match *method {
            Method::GET => {
                let deployment =
                    url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
                        .find(|(k, _)| k == "deploymentId")
                        .map(|(_, v)| v.into_owned());
                let values = resources(db, aid, "stages")?
                    .into_iter()
                    .filter(|s| {
                        deployment
                            .as_ref()
                            .is_none_or(|id| s["deploymentId"] == *id)
                    })
                    .collect::<Vec<_>>();
                Ok((StatusCode::OK, json!({"item":values})))
            }
            Method::POST => {
                let name = required(input, "stageName")?;
                let deployment = required(input, "deploymentId")?;
                resource(db, aid, "deployments", deployment)?;
                if resources(db, aid, "stages")?
                    .iter()
                    .any(|v| v["stageName"] == name)
                {
                    return Err(conflict("Stage already exists"));
                }
                let value = stage_document(name, deployment, input);
                validation::stage(&value)?;
                versions::check_stage(db, aid, &value)?;
                save(db, aid, "stages", name, &value)?;
                publish_endpoint(db, aid)?;
                Ok((StatusCode::CREATED, value))
            }
            _ => Err(Error::unsupported("Stage operation")),
        };
    }
    if p.len() == 6 && p[4..] == ["cache", "authorizers"] && *method == Method::DELETE {
        resource(db, aid, "stages", p[3])?;
        authorizers::flush(db, aid, p[3])?;
        return Ok((StatusCode::ACCEPTED, json!({})));
    }
    if p.len() != 4 {
        return Err(missing());
    }
    let name = p[3];
    let mut value = resource(db, aid, "stages", name)?;
    match *method {
        Method::GET => Ok((StatusCode::OK, value)),
        Method::DELETE => {
            usage::remove_stage(db, ctx, aid, Some(name))?;
            db.execute("DELETE FROM rest_gateway_mappings WHERE api=?1 AND json_extract(document,'$.stage')=?2", params![aid, name])?;
            delete(db, aid, "stages", name)?;
            db.execute(
                "DELETE FROM rest_gateway_authorizer_generations WHERE api=?1 AND stage=?2",
                params![aid, name],
            )?;
            Ok((StatusCode::ACCEPTED, json!({})))
        }
        Method::PATCH => {
            validation::patch(
                &mut value,
                input,
                &[
                    "deploymentId",
                    "description",
                    "variables",
                    "cacheClusterEnabled",
                    "cacheClusterSize",
                    "tracingEnabled",
                    "documentationVersion",
                ],
            )?;
            validation::stage(&value)?;
            versions::check_stage(db, aid, &value)?;
            resource(db, aid, "deployments", required(&value, "deploymentId")?)?;
            value["lastUpdatedDate"] = now();
            save(db, aid, "stages", name, &value)?;
            publish_endpoint(db, aid)?;
            Ok((StatusCode::OK, value))
        }
        _ => Err(Error::unsupported("Stage operation")),
    }
}
fn tags(
    db: &Connection,
    ctx: &Context,
    method: &Method,
    uri: &Uri,
    input: &Value,
) -> Result<(StatusCode, Value), Error> {
    let arn = decode(uri.path().strip_prefix("/tags/").expect("tag path"))?;
    let root = format!("arn:{}:apigateway:{}::/", ctx.partition(), ctx.region);
    if let Some(path) = arn.strip_prefix(&root)
        && let Some((kind, id)) = path.split_once('/')
        && matches!(kind, "apikeys" | "usageplans")
    {
        return usage::tags(db, ctx, method, uri, input, kind, id);
    }
    let path = arn.strip_prefix(&root).ok_or_else(missing)?;
    let parts = path.split('/').collect::<Vec<_>>();
    let mut value = match parts.as_slice() {
        ["vpclinks", id] => vpc_links::load(db, ctx, id)?,
        ["domainnames", name] => domains::load(db, ctx, name)?,
        ["restapis", aid] => api(db, ctx, aid)?,
        ["restapis", aid, "stages", stage] => {
            api(db, ctx, aid)?;
            resource(db, aid, "stages", stage)?
        }
        _ => return Err(missing()),
    };
    match *method {
        Method::GET => return Ok((StatusCode::OK, json!({"tags":value["tags"]}))),
        Method::PUT => {
            validation::tags(&input["tags"])?;
            for (key, v) in input["tags"].as_object().expect("tags") {
                value["tags"][key] = v.clone();
            }
            validation::tags(&value["tags"])?;
        }
        Method::DELETE => {
            for (_, key) in url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
                .filter(|(k, _)| k == "tagKeys")
            {
                value["tags"]
                    .as_object_mut()
                    .expect("tags")
                    .remove(key.as_ref());
            }
        }
        _ => return Err(Error::unsupported("Tag operation")),
    }
    match parts.as_slice() {
        ["vpclinks", _] => vpc_links::save(db, ctx, &value)?,
        ["domainnames", name] => {
            db.execute("UPDATE apigateway_domains SET document=?4 WHERE account=?1 AND region=?2 AND name=?3", params![ctx.account,ctx.region,name,value.to_string()])?;
        }
        ["restapis", aid] => save_api(db, aid, &value)?,
        ["restapis", aid, "stages", stage] => save(db, aid, "stages", stage, &value)?,
        _ => return Err(missing()),
    }
    Ok((StatusCode::NO_CONTENT, json!({})))
}

fn publish_endpoint(db: &Connection, aid: &str) -> Result<(), Error> {
    db.execute("UPDATE rest_gateway_apis SET disabled=coalesce(json_extract(document,'$.disableExecuteApiEndpoint'),0) WHERE id=?1",[aid])?;
    Ok(())
}

fn account(
    db: &Connection,
    ctx: &Context,
    method: &Method,
    input: &Value,
) -> Result<(StatusCode, Value), Error> {
    let mut role: Option<String> = db.query_row(
        "SELECT cloudwatch_role FROM rest_gateway_accounts WHERE account=?1 AND region=?2",
        params![ctx.account, ctx.region], |row| row.get(0),
    ).optional()?;
    if *method == Method::PATCH {
        let operations = input["patchOperations"].as_array().filter(|ops| !ops.is_empty())
            .ok_or_else(|| invalid("patchOperations is required"))?;
        for op in operations {
            match (required(op, "op")?, required(op, "path")?) {
                ("replace", "/cloudwatchRoleArn") => {
                    // Providers clear this optional setting with an empty replacement.
                    role = match op.get("value").and_then(Value::as_str) {
                        None | Some("") => None,
                        Some(arn) if validation::role_account(arn)? == ctx.account
                            && arn.split(':').nth(1) == Some(ctx.partition()) => Some(arn.to_owned()),
                        _ => return Err(invalid("Expected a role ARN for the current account")),
                    };
                }
                ("add", "/features") if op["value"] == "UsagePlans" => {}
                _ => return Err(invalid("Unsupported account patch operation")),
            }
        }
        if let Some(arn) = &role {
            db.execute("INSERT INTO rest_gateway_accounts(account,region,cloudwatch_role) VALUES(?1,?2,?3)
                ON CONFLICT(account,region) DO UPDATE SET cloudwatch_role=excluded.cloudwatch_role",
                params![ctx.account, ctx.region, arn])?;
        } else {
            db.execute("DELETE FROM rest_gateway_accounts WHERE account=?1 AND region=?2", params![ctx.account, ctx.region])?;
        }
    } else if *method != Method::GET {
        return Err(missing());
    }
    // Published account defaults; local execution does not impose these rate limits.
    // https://docs.aws.amazon.com/apigateway/latest/developerguide/limits.html
    let reduced = matches!(ctx.region.as_str(), "af-south-1" | "eu-south-1" | "ap-southeast-3" | "me-central-1" | "ap-south-2" | "ap-southeast-4" | "eu-south-2" | "eu-central-2" | "il-central-1" | "ca-west-1" | "ap-southeast-5" | "ap-southeast-7" | "mx-central-1");
    let mut value = json!({"throttleSettings":{"rateLimit":if reduced {2500.0} else {10000.0},"burstLimit":if reduced {1250} else {5000}},"features":["UsagePlans"]});
    if let Some(arn) = role {
        value["cloudwatchRoleArn"] = json!(arn);
    }
    Ok((StatusCode::OK, value))
}
