use super::*;

pub(super) fn dispatch(
    db: &Connection,
    ctx: &Context,
    method: &Method,
    uri: &Uri,
    input: &Value,
    zones: &[Value],
) -> Result<(StatusCode, Value), Error> {
    let path = path(uri)?;
    if path.first().is_some_and(|v| v == "v2")
        && matches!(path.get(1).map(String::as_str), Some("portals" | "portalproducts"))
    {
        return portals::dispatch(db, ctx, method, uri, &path[1..], input);
    }
    if path.first().is_none_or(|part| part != "v2") || !matches!(path.get(1).map(String::as_str), Some("apis" | "tags" | "vpclinks" | "domainnames")) {
        return Err(Error::unsupported("API Gateway v2 resource path"));
    }
    if path.get(1).is_some_and(|v| v == "domainnames") {
        return domains::dispatch(db, ctx, method, uri, &path, input);
    }
    if path.get(1).is_some_and(|v| v == "vpclinks") {
        return vpc_links::dispatch(db, ctx, method, uri, &path, input);
    }
    if *method == Method::PUT && matches!(path.len(), 2 | 3) {
        return super::openapi::import(db, ctx, uri, path.get(2).map(String::as_str), input, zones);
    }
    if path.get(1).is_some_and(|v| v == "tags") {
        return tags(db, ctx, method, uri, &path[2..].join("/"), input);
    }
    if *method == Method::POST || *method == Method::PATCH {
        for key in [
            "apiId",
            "apiEndpoint",
            "apiGatewayManaged",
            "createdDate",
            "lastUpdatedDate",
            "integrationId",
            "routeId",
            "autoDeployed",
            "deploymentStatus",
        ] {
            if input.get(key).is_some() {
                return Err(invalid(format!("{key} is read-only")));
            }
        }
    }
    let mut status = StatusCode::OK;
    let output = if path.len() == 2 {
        if *method == Method::GET {
            let mut stmt = db.prepare("SELECT id,document FROM apigateway_apis WHERE account=?1 AND region=?2 ORDER BY id")?;
            let rows = stmt
                .query_map(params![ctx.account, ctx.region], |r| {
                    Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            let rows = rows
                .into_iter()
                .map(|(id, doc)| Ok((id, serde_json::from_str(&doc)?)))
                .collect::<Result<Vec<_>, Error>>()?;
            page(ctx, uri, rows)?
        } else if *method == Method::POST {
            validation::validate("apis", input)?;
            required(input, "name")?;
            required(input, "protocolType")?;
            if input["protocolType"] == "WEBSOCKET" {
                required(input, "routeSelectionExpression")?;
                for key in ["target", "routeKey", "corsConfiguration"] {
                    if input.get(key).is_some() {
                        return Err(invalid(format!("{key} is not supported for WebSocket APIs")));
                    }
                }
            }
            if input.get("routeKey").is_some() && input.get("target").is_none() {
                return Err(invalid("routeKey requires a quick-create target"));
            }
            let id = id();
            let mut value = json!({"apiId":id,"name":input["name"],"protocolType":"HTTP","routeSelectionExpression":"$request.method $request.path","apiKeySelectionExpression":"$request.header.x-api-key","ipAddressType":"ipv4","apiGatewayManaged":false,"disableExecuteApiEndpoint":false,"createdDate":now(),"tags":{}});
            merge(&mut value, input);
            value.as_object_mut().expect("object").remove("target");
            value.as_object_mut().expect("object").remove("routeKey");
            db.execute(
                "INSERT INTO apigateway_apis(id,account,region,document) VALUES(?1,?2,?3,?4)",
                params![id, ctx.account, ctx.region, value.to_string()],
            )?;
            if let Some(target) = input.get("target") {
                let integration_id = super::id();
                let mut integration = json!({"integrationId":integration_id,"apiGatewayManaged":true,"connectionType":"INTERNET","timeoutInMillis":30000});
                quick_target(&mut integration, target)?;
                save(db, &id, "integrations", &integration_id, &integration)?;
                let route_id = super::id();
                let route = json!({"routeId":route_id,"routeKey":input.get("routeKey").cloned().unwrap_or(json!("$default")),"target":format!("integrations/{integration_id}"),"authorizationType":"NONE","apiGatewayManaged":true});
                validation::validate("routes", &route)?;
                save(db, &id, "routes", &route_id, &route)?;
                let stage = json!({"stageName":"$default","autoDeploy":true,"apiGatewayManaged":true,"createdDate":now(),"lastUpdatedDate":now(),"tags":{},"stageVariables":{},"defaultRouteSettings":{}});
                save(db, &id, "stages", "$default", &stage)?;
                auto_deploy(db, &id)?;
            }
            status = StatusCode::CREATED;
            endpoint(ctx, value)
        } else {
            return Err(Error::unsupported(method.as_str()));
        }
    } else {
        let api_id = path.get(2).ok_or_else(missing)?;
        let mut api_value = api(db, ctx, api_id)?;
        let websocket = api_value["protocolType"] == "WEBSOCKET";
        if path.len() == 4 && path[3] == "cors" && *method == Method::DELETE {
            api_value.as_object_mut().expect("object").remove("corsConfiguration");
            db.execute(
                "UPDATE apigateway_apis SET document=?2 WHERE id=?1",
                params![api_id, api_value.to_string()],
            )?;
            auto_deploy(db, api_id)?;
            return Ok((StatusCode::NO_CONTENT, json!({})));
        }
        if path.len() == 3 {
            match method.as_str() {
                "GET" => endpoint(ctx, api_value),
                "PATCH" => {
                    let mut updated = api_value.clone();
                    merge(&mut updated, input);
                    validation::validate("apis", &updated)?;
                    if updated["protocolType"] == "WEBSOCKET" {
                        required(&updated, "routeSelectionExpression")?;
                        for key in ["target", "routeKey", "corsConfiguration"] {
                            if input.get(key).is_some() {
                                return Err(invalid(format!("{key} is not supported for WebSocket APIs")));
                            }
                        }
                    }
                    if input.get("protocolType").is_some() {
                        return Err(invalid("Cannot update protocolType"));
                    }
                    if input.get("target").is_some() || input.get("routeKey").is_some() {
                        let (route_id, mut route) = resources(db, api_id, "routes")?
                            .into_iter()
                            .find(|(_, v)| v["apiGatewayManaged"] == true)
                            .ok_or_else(|| invalid("API has no quick-create route"))?;
                        if let Some(target) = input.get("target") {
                            let (integration_id, mut integration) =
                                match resources(db, api_id, "integrations")?
                                    .into_iter()
                                    .find(|(_, v)| v["apiGatewayManaged"] == true)
                                {
                                    Some(value) => value,
                                    // The first release identified quick-create resources by their managed route.
                                    None => {
                                        let integration_id = required(&route, "target")?
                                            .strip_prefix("integrations/")
                                            .ok_or_else(|| {
                                                invalid("Invalid quick-create integration")
                                            })?;
                                        (
                                            integration_id.to_owned(),
                                            resource(db, api_id, "integrations", integration_id)?,
                                        )
                                    }
                                };
                            quick_target(&mut integration, target)?;
                            save(db, api_id, "integrations", &integration_id, &integration)?;
                        }
                        if let Some(key) = input.get("routeKey") {
                            route["routeKey"] = key.clone();
                            validation::validate("routes", &route)?;
                            relations(db, ctx, api_id, "routes", &route_id, &route, input, zones)?;
                            save(db, api_id, "routes", &route_id, &route)?;
                        }
                    }
                    merge(&mut api_value, input);
                    api_value.as_object_mut().expect("object").remove("target");
                    api_value
                        .as_object_mut()
                        .expect("object")
                        .remove("routeKey");
                    db.execute(
                        "UPDATE apigateway_apis SET document=?2 WHERE id=?1",
                        params![api_id, api_value.to_string()],
                    )?;
                    auto_deploy(db, api_id)?;
                    endpoint(ctx, api_value)
                }
                "DELETE" => {
                    db.execute("DELETE FROM apigateway_apis WHERE id=?1", [api_id])?;
                    status = StatusCode::NO_CONTENT;
                    json!({})
                }
                _ => return Err(Error::unsupported(method.as_str())),
            }
        } else {
            let kind = &path[3];
            if path.len() >= 6 && matches!((kind.as_str(), path[5].as_str()),
                ("routes", "routeresponses" | "requestparameters") | ("integrations", "integrationresponses"))
            {
                if !websocket {
                    return Err(invalid("Response resources require a WebSocket API"));
                }
                let result = responses::dispatch(db, ctx, method, uri, &path, input)?;
                if *method != Method::GET {
                    auto_deploy(db, api_id)?;
                }
                return Ok(result);
            }
            let validate = if websocket && matches!(kind.as_str(), "routes" | "integrations") {
                validation::websocket
            } else {
                validation::validate
            };
            if kind == "models" {
                if api_value["protocolType"] != "WEBSOCKET" {
                    return Err(invalid("Models are only supported for WebSocket APIs"));
                }
                return models::dispatch(db, ctx, method, uri, &path, input);
            }
            if websocket && !matches!(kind.as_str(), "routes" | "integrations" | "deployments" | "stages") {
                return Err(Error::unsupported(kind));
            }
            if path.len() == 7
                && kind == "stages"
                && path[5] == "routesettings"
                && *method == Method::DELETE
            {
                let mut stage = resource(db, api_id, "stages", &path[4])?;
                if let Some(settings) = stage["routeSettings"].as_object_mut() {
                    settings.remove(&path[6]);
                }
                stage["lastUpdatedDate"] = json!(now());
                save(db, api_id, "stages", &path[4], &stage)?;
                db.execute("DELETE FROM apigateway_throttle WHERE api=?1 AND stage=?2 AND route=?3", params![api_id, path[4], path[6]])?;
                return Ok((StatusCode::NO_CONTENT, json!({})));
            }
            let key = match kind.as_str() {
                "integrations" => "integrationId",
                "routes" => "routeId",
                "authorizers" => "authorizerId",
                "stages" => "stageName",
                "deployments" => "deploymentId",
                _ => return Err(Error::unsupported(kind)),
            };
            if path.len() == 7
                && kind == "stages"
                && path[5] == "cache"
                && path[6] == "authorizers"
                && *method == Method::DELETE
            {
                resource(db, api_id, "stages", &path[4])?;
                reset_authorizers(db, api_id, &path[4])?;
                return Ok((StatusCode::NO_CONTENT, json!({})));
            }
            if path.len() > 5 {
                return Err(Error::unsupported(uri.path()));
            }
            if path.len() == 4 && *method == Method::GET {
                page(ctx, uri, resources(db, api_id, kind)?)?
            } else if path.len() == 4 && *method == Method::POST {
                validate(kind, input)?;
                let id = if kind == "stages" {
                    required(input, "stageName")?.into()
                } else {
                    super::id()
                };
                if kind == "stages" && resource(db, api_id, kind, &id).is_ok() {
                    return Err(conflict("Stage already exists"));
                }
                let mut value = match kind.as_str() {
                    "integrations" => {
                        required(input, "integrationType")?;
                        if websocket {
                            json!({"connectionType":"INTERNET","timeoutInMillis":29000})
                        } else {
                            json!({"connectionType":"INTERNET","timeoutInMillis":30000,"payloadFormatVersion":"1.0"})
                        }
                    }
                    "authorizers" => {
                        required(input, "authorizerType")?;
                        required(input, "name")?;
                        json!({})
                    }
                    "routes" => {
                        required(input, "routeKey")?;
                        json!({"authorizationType":"NONE","apiGatewayManaged":false})
                    }
                    "stages" => {
                        json!({"autoDeploy":false,"createdDate":now(),"lastUpdatedDate":now(),"tags":{},"stageVariables":{},"defaultRouteSettings":{}})
                    }
                    _ => {
                        json!({"autoDeployed":false,"createdDate":now(),"deploymentStatus":"DEPLOYED"})
                    }
                };
                merge(&mut value, input);
                value[key] = json!(id);
                validate(kind, &value)?;
                relations(db, ctx, api_id, kind, &id, &value, input, zones)?;
                if kind == "deployments" {
                    let snapshot = snapshot(db, api_id)?;
                    if snapshot["routes"].as_array().is_none_or(Vec::is_empty) {
                        return Err(invalid("Cannot deploy an API with no routes"));
                    }
                    value.as_object_mut().expect("object").remove("stageName");
                    save(db, api_id, kind, &id, &value)?;
                    db.execute("UPDATE apigateway_resources SET snapshot=?3 WHERE api=?1 AND kind='deployments' AND id=?2",params![api_id,id,snapshot.to_string()])?;
                    if let Some(stage) = input["stageName"].as_str() {
                        let mut stage_value = resource(db, api_id, "stages", stage)?;
                        stage_value["deploymentId"] = json!(id);
                        stage_value["lastUpdatedDate"] = json!(now());
                        save(db, api_id, "stages", stage, &stage_value)?;
                    }
                } else {
                    save(db, api_id, kind, &id, &value)?;
                    auto_deploy(db, api_id)?;
                }
                status = StatusCode::CREATED;
                resource(db, api_id, kind, &id)?
            } else if path.len() == 5 {
                let id = &path[4];
                let mut value = resource(db, api_id, kind, id)?;
                match method.as_str() {
                    "GET" => value,
                    "PATCH" => {
                        validate(kind, input)?;
                        if input.get(key).is_some() {
                            return Err(invalid("Resource identifier cannot be changed"));
                        }
                        let mut patch = input.clone();
                        if kind == "authorizers"
                            && let Some(configuration) = input.get("jwtConfiguration")
                        {
                            let mut merged = value["jwtConfiguration"].clone();
                            merge(&mut merged, configuration);
                            patch["jwtConfiguration"] = merged;
                        }
                        merge(&mut value, &patch);
                        validate(kind, &value)?;
                        relations(db, ctx, api_id, kind, id, &value, input, zones)?;
                        if kind == "stages" {
                            value["lastUpdatedDate"] = json!(now());
                            if input.get("routeSettings").is_some() || input.get("defaultRouteSettings").is_some() {
                                db.execute("DELETE FROM apigateway_throttle WHERE api=?1 AND stage=?2", params![api_id, id])?;
                            }
                        }
                        save(db, api_id, kind, id, &value)?;
                        if kind != "deployments" {
                            auto_deploy(db, api_id)?;
                        }
                        resource(db, api_id, kind, id)?
                    }
                    "DELETE" => {
                        if kind == "authorizers"
                            && resources(db, api_id, "routes")?
                                .iter()
                                .any(|(_, v)| v["authorizerId"] == *id)
                        {
                            return Err(conflict("Authorizer is still referenced by a route"));
                        }
                        if kind == "integrations"
                            && resources(db, api_id, "routes")?
                                .iter()
                                .any(|(_, v)| v["target"] == format!("integrations/{id}"))
                        {
                            return Err(conflict("Integration is still referenced by a route"));
                        }
                        if kind == "deployments"
                            && resources(db, api_id, "stages")?
                                .iter()
                                .any(|(_, v)| v["deploymentId"] == *id)
                        {
                            return Err(conflict("Deployment is still referenced by a stage"));
                        }
                        if kind == "stages" {
                            db.execute("DELETE FROM apigateway_api_mappings WHERE api=?1 AND json_extract(document,'$.stage')=?2", params![api_id,id])?;
                            db.execute("DELETE FROM apigateway_authorizer_generations WHERE api=?1 AND stage=?2", params![api_id,id])?;
                            db.execute("DELETE FROM apigateway_throttle WHERE api=?1 AND stage=?2", params![api_id,id])?;
                        }
                        if matches!(kind.as_str(), "routes" | "integrations") && websocket {
                            let prefix = if kind == "routes" { "routeresponses" } else { "integrationresponses" };
                            db.execute("DELETE FROM apigateway_resources WHERE api=?1 AND kind=?2",
                                params![api_id, format!("{prefix}/{id}")])?;
                        }
                        db.execute(
                            "DELETE FROM apigateway_resources WHERE api=?1 AND kind=?2 AND id=?3",
                            params![api_id, kind, id],
                        )?;
                        if kind != "deployments" {
                            auto_deploy(db, api_id)?;
                        }
                        status = StatusCode::NO_CONTENT;
                        json!({})
                    }
                    _ => return Err(Error::unsupported(method.as_str())),
                }
            } else {
                return Err(Error::unsupported(uri.path()));
            }
        }
    };
    Ok((status, output))
}
fn quick_target(value: &mut Value, target: &Value) -> Result<(), Error> {
    let lambda = target.as_str().is_some_and(|v| v.starts_with("arn:"));
    value["integrationType"] = json!(if lambda { "AWS_PROXY" } else { "HTTP_PROXY" });
    value["integrationMethod"] = json!(if lambda { "POST" } else { "ANY" });
    value["payloadFormatVersion"] = json!(if lambda { "2.0" } else { "1.0" });
    value["integrationUri"] = target.clone();
    value["apiGatewayManaged"] = json!(true);
    validation::validate("integrations", value)
}
pub(super) fn merge(value: &mut Value, input: &Value) {
    for (k, v) in input.as_object().expect("input object") {
        if k == "tlsConfig" && v["serverNameToVerify"].as_str().is_none_or(str::is_empty) {
            value.as_object_mut().expect("object").remove(k);
        } else {
            value[k] = v.clone();
        }
    }
}
fn endpoint(ctx: &Context, mut value: Value) -> Value {
    value["apiEndpoint"] = json!(format!(
        "{}/_aws/apigateway/{}",
        ctx.endpoint,
        value["apiId"].as_str().expect("API ID")
    ));
    value
}
fn relations(
    db: &Connection,
    ctx: &Context,
    api: &str,
    kind: &str,
    id: &str,
    value: &Value,
    input: &Value,
    zones: &[Value],
) -> Result<(), Error> {

    if kind == "integrations" && value["integrationType"] != "MOCK" {
        required(value, "integrationUri")?;
    }
    if kind == "integrations" && value["connectionType"] == "VPC_LINK" {
        vpc_links::validate(db, ctx, value, zones)?;
    }
    if kind == "authorizers" {
        authorizers::configuration(value)?;
        for (_, route) in resources(db, api, "routes")? {
            if route["authorizerId"] == id
                && ((route["authorizationType"] == "JWT") != (value["authorizerType"] == "JWT"))
            {
                return Err(invalid("Authorizer type conflicts with an existing route"));
            }
        }
    }
    if kind == "routes" {
        if value["authorizationType"] == "JWT" || value["authorizationType"] == "CUSTOM" {
            let authorizer = resource(db, api, "authorizers", required(value, "authorizerId")?)?;
            let expected = if value["authorizationType"] == "JWT" {
                "JWT"
            } else {
                "REQUEST"
            };
            if authorizer["authorizerType"] != expected {
                return Err(invalid(
                    "Route authorization type does not match authorizer",
                ));
            }
        } else if value["authorizerId"]
            .as_str()
            .is_some_and(|v| !v.is_empty())
        {
            return Err(invalid("Authorizer requires JWT or CUSTOM authorization"));
        }
        if value["authorizationType"] != "JWT"
            && value["authorizationScopes"]
                .as_array()
                .is_some_and(|v| !v.is_empty())
        {
            return Err(invalid("Scopes require JWT authorization"));
        }
        if let Some(target) = value["target"].as_str().filter(|v| !v.is_empty()) {
            resource(
                db,
                api,
                "integrations",
                target
                    .strip_prefix("integrations/")
                    .ok_or_else(|| invalid("Invalid integration target"))?,
            )?;
        }
        let key = required(value, "routeKey")?;
        for (other, route) in resources(db, api, kind)? {
            if other == id {
                continue;
            }
            let other_key = required(&route, "routeKey")?;
            if key == other_key {
                return Err(conflict("Route already exists"));
            }
            if let (Some((method, path)), Some((other_method, other_path))) =
                (key.split_once(' '), other_key.split_once(' '))
            {
                if method != other_method {
                    continue;
                }
                for (segment, other) in path.split('/').zip(other_path.split('/')) {
                    if segment == other {
                        continue;
                    }
                    if segment.starts_with('{') && other.starts_with('{') {
                        return Err(invalid("Route parameters conflict at the same path level"));
                    }
                    break;
                }
            }
        }
    }
    if kind == "stages" {
        if value["autoDeploy"] == true && input.get("deploymentId").is_some() {
            return Err(invalid(
                "Cannot set deploymentId when autoDeploy is enabled",
            ));
        }
        if let Some(deployment) = value["deploymentId"].as_str().filter(|v| !v.is_empty()) {
            resource(db, api, "deployments", deployment)?;
        }
    }
    if kind == "deployments"
        && let Some(stage) = value["stageName"].as_str()
        && resource(db, api, "stages", stage)?["autoDeploy"] == true
    {
        return Err(invalid("Cannot manually deploy an autoDeploy stage"));
    }
    Ok(())
}
fn snapshot(db: &Connection, api_id: &str) -> Result<Value, Error> {
    let doc: String = db.query_row(
        "SELECT document FROM apigateway_apis WHERE id=?1",
        [api_id],
        |r| r.get(0),
    )?;
    let mut value = json!({"api":serde_json::from_str::<Value>(&doc)?,"routes":resources(db,api_id,"routes")?.into_iter().map(|(_,v)|v).collect::<Vec<_>>(),"integrations":resources(db,api_id,"integrations")?.into_iter().map(|(_,v)|v).collect::<Vec<_>>(),"authorizers":resources(db,api_id,"authorizers")?.into_iter().map(|(_,v)|v).collect::<Vec<_>>()});
    if value["api"]["protocolType"] == "WEBSOCKET" {
        let mut statement = db.prepare(
            "SELECT kind,document FROM apigateway_resources WHERE api=?1 AND
             (kind GLOB 'routeresponses/*' OR kind GLOB 'integrationresponses/*') ORDER BY kind,id",
        )?;
        let mut rows = statement.query([api_id])?;
        let mut responses = std::collections::BTreeMap::<String, Vec<Value>>::new();
        while let Some(row) = rows.next()? {
            responses.entry(row.get(0)?).or_default().push(serde_json::from_str(&row.get::<_, String>(1)?)?);
        }
        value["responses"] = json!(responses);
    }
    if value["integrations"].as_array().expect("integrations").iter().any(|v| matches!(v["integrationType"].as_str(), Some("AWS_PROXY" | "AWS")))
        || value["routes"].as_array().expect("routes").iter().any(|v| v["authorizationType"] == "CUSTOM")
    {
        local_lambda(db, api_id)?;
    }
    Ok(value)
}
pub(super) fn auto_deploy(db: &Connection, api: &str) -> Result<(), Error> {
    let stages = resources(db, api, "stages")?
        .into_iter()
        .filter(|(_, v)| v["autoDeploy"] == true)
        .collect::<Vec<_>>();
    if stages.is_empty() {
        return Ok(());
    }
    let snapshot = snapshot(db, api)?.to_string();
    let mut pending = Vec::new();
    let mut existing = None;
    for (stage_id, stage) in stages {
        if let Some(previous) = stage["deploymentId"].as_str() {
            let old: Option<String> = db.query_row("SELECT snapshot FROM apigateway_resources WHERE api=?1 AND kind='deployments' AND id=?2",params![api,previous],|r|r.get(0)).optional()?.flatten();
            if old.as_deref() == Some(&snapshot) {
                existing = Some(previous.to_owned());
                continue;
            }
        }
        pending.push((stage_id, stage));
    }
    if !pending.is_empty() {
        let id = match existing {
            Some(id) => id,
            None => {
                let id = id();
                let deployment = json!({"deploymentId":id,"autoDeployed":true,"createdDate":now(),"deploymentStatus":"DEPLOYED"});
                save(db, api, "deployments", &id, &deployment)?;
                db.execute("UPDATE apigateway_resources SET snapshot=?3 WHERE api=?1 AND kind='deployments' AND id=?2",params![api,id,snapshot])?;
                id
            }
        };
        for (stage_id, mut stage) in pending {
            stage["deploymentId"] = json!(id);
            stage["lastUpdatedDate"] = json!(now());
            save(db, api, "stages", &stage_id, &stage)?;
        }
    }
    Ok(())
}
pub(super) fn page(ctx: &Context, uri: &Uri, rows: Vec<(String, Value)>) -> Result<Value, Error> {
    let query = url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
        .collect::<std::collections::BTreeMap<_, _>>();
    let size = query
        .get("maxResults")
        .map(|v| {
            v.parse::<usize>()
                .map_err(|_| invalid("Invalid maxResults"))
        })
        .transpose()?
        .unwrap_or(100);
    if !(1..=500).contains(&size) {
        return Err(invalid("maxResults must be between 1 and 500"));
    }
    let scope = format!("{}:{}:{}", ctx.account, ctx.region, uri.path());
    let after = if let Some(token) = query.get("nextToken") {
        let raw = URL_SAFE_NO_PAD
            .decode(token.as_bytes())
            .map_err(|_| invalid("Invalid nextToken"))?;
        let value: Value =
            serde_json::from_slice(&raw).map_err(|_| invalid("Invalid nextToken"))?;
        if value["scope"] != scope {
            return Err(invalid("Invalid nextToken scope"));
        }
        Some(required(&value, "after")?.to_owned())
    } else {
        None
    };
    let mut rows = rows
        .into_iter()
        .filter(|(id, _)| after.as_ref().is_none_or(|after| id > after))
        .take(size + 1)
        .collect::<Vec<_>>();
    let more = rows.len() > size;
    rows.truncate(size);
    let mut output = json!({"items":rows.iter().map(|(_,v)| if uri.path() == "/v2/apis" { endpoint(ctx,v.clone()) } else { v.clone() }).collect::<Vec<_>>()});
    if more {
        output["nextToken"] = json!(
            URL_SAFE_NO_PAD
                .encode(json!({"scope":scope,"after":rows.last().expect("page").0}).to_string())
        );
    }
    Ok(output)
}
fn tags(
    db: &Connection,
    ctx: &Context,
    method: &Method,
    uri: &Uri,
    arn: &str,
    input: &Value,
) -> Result<(StatusCode, Value), Error> {
    let prefix = format!("arn:{}:apigateway:{}::/", ctx.partition(), ctx.region);
    let portal_prefix = format!("arn:{}:apigateway:{}:{}:/", ctx.partition(), ctx.region, ctx.account);
    let portal = arn.starts_with(&portal_prefix);
    let parts = arn
        .strip_prefix(if portal { &portal_prefix } else { &prefix })
        .ok_or_else(missing)?
        .split('/')
        .collect::<Vec<_>>();
    let id = *parts.get(1).ok_or_else(missing)?;
    let link = parts[0] == "vpclinks";
    let domain = parts[0] == "domainnames";
    let (mut value, stage) = if portal {
        if parts.len() != 2 || !matches!(parts[0], "portals" | "portalproducts") {
            return Err(missing());
        }
        (portals::load(db, ctx, parts[0], "", id)?, None)
    } else if link && parts.len() == 2 {
        (vpc_links::load(db, ctx, id)?.0, None)
    } else if domain && parts.len() == 2 {
        (domains::load(db, ctx, id)?, None)
    } else if parts[0] == "apis" {
        let value = api(db, ctx, id)?;
        if parts.len() == 4 && parts[2] == "stages" {
            (resource(db, id, "stages", parts[3])?, Some(parts[3]))
        } else if parts.len() == 2 {
            (value, None)
        } else {
            return Err(missing());
        }
    } else {
        return Err(missing());
    };
    if *method == Method::GET {
        return Ok((
            StatusCode::OK,
            json!({"tags":value.get("tags").cloned().unwrap_or(json!({}))}),
        ));
    }
    if *method == Method::POST {
        validation::tags(&input["tags"])?;
        if !value["tags"].is_object() {
            value["tags"] = json!({});
        }
        merge(&mut value["tags"], &input["tags"]);
        validation::tags(&value["tags"])?;
    } else if *method == Method::DELETE {
        for (_, key) in url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
            .filter(|(k, _)| k == "tagKeys")
        {
            if let Some(tags) = value["tags"].as_object_mut() {
                tags.remove(key.as_ref());
            }
        }
    } else {
        return Err(Error::unsupported(method.as_str()));
    }
    if portal {
        portals::save(db, ctx, parts[0], "", id, &value)?;
    } else if link {
        vpc_links::save(db, id, &value)?;
    } else if domain {
        domains::save(db, ctx, id, &value)?;
    } else if let Some(stage) = stage {
        save(db, id, "stages", stage, &value)?;
    } else {
        db.execute(
            "UPDATE apigateway_apis SET document=?2 WHERE id=?1",
            params![id, value.to_string()],
        )?;
    }
    Ok((
        if *method == Method::POST {
            StatusCode::CREATED
        } else {
            StatusCode::NO_CONTENT
        },
        json!({}),
    ))
}

fn reset_authorizers(db: &Connection, api: &str, stage: &str) -> Result<(), Error> {
    db.execute("INSERT INTO apigateway_authorizer_generations(api,stage,generation) VALUES(?1,?2,?3) ON CONFLICT(api,stage) DO UPDATE SET generation=excluded.generation", params![api,stage,uuid::Uuid::new_v4().to_string()])?;
    db.execute(
        "DELETE FROM apigateway_authorizer_cache WHERE api=?1 AND stage=?2",
        params![api, stage],
    )?;
    Ok(())
}

pub(super) fn path(uri: &Uri) -> Result<Vec<String>, Error> {
    uri.path()
        .trim_end_matches('/')
        .split('/')
        .skip(1)
        .map(|v| {
            percent_encoding::percent_decode_str(v)
                .decode_utf8()
                .map(|v| v.into_owned())
                .map_err(|_| invalid("Invalid path"))
        })
        .collect::<Result<Vec<_>, _>>()
}
