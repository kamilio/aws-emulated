use super::*;
mod authorizer;
mod lambda;
mod proxy;
mod mapping;
mod websocket;
use std::{collections::BTreeMap, net::SocketAddr, time::Duration};

const LIMIT: usize = 10 * 1024 * 1024;
struct Request<'a> {
    ctx: Context,
    api: String,
    stage: Value,
    route: Value,
    parameters: BTreeMap<String, String>,
    authorization: Option<Value>,
    domain: Option<&'a str>,
    raw_path: &'a str,
    route_path: &'a str,
    peer: SocketAddr,
    method: &'a Method,
    uri: &'a Uri,
    headers: &'a HeaderMap,
    body: Bytes,
    id: String,
}
#[allow(clippy::too_many_arguments)]
pub async fn invoke(
    store: &Store,
    #[cfg(feature = "ecs")] tasks: &std::sync::Arc<crate::ecs::Tasks>,
    #[cfg(feature = "lambda")] runtimes: &std::sync::Arc<crate::lambda::Runtimes>,
    endpoint: &str,
    peer: SocketAddr,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: Bytes,
) -> Response {
    invoke_discovered(store, #[cfg(feature = "ecs")] tasks, #[cfg(feature = "lambda")] runtimes,
        endpoint, peer, method, uri, headers, body, None, #[cfg(feature = "discovery")] None).await
}

#[allow(clippy::too_many_arguments)]
pub async fn invoke_discovered(
    store: &Store,
    #[cfg(feature = "ecs")] tasks: &std::sync::Arc<crate::ecs::Tasks>,
    #[cfg(feature = "lambda")] runtimes: &std::sync::Arc<crate::lambda::Runtimes>,
    endpoint: &str,
    peer: SocketAddr,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: Bytes,
    socket: Option<(axum::extract::WebSocketUpgrade, std::sync::Arc<Store>)>,
    #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    let result = async {
        if body.len()>LIMIT { return Err(failure(StatusCode::PAYLOAD_TOO_LARGE,"Request exceeds 10 MiB")); }
        let floci = uri.path().starts_with("/execute-api/");
        let direct = uri.path().strip_prefix("/_aws/apigateway/").or_else(|| uri.path().strip_prefix("/execute-api/"));
        let domain = if direct.is_none() { domains::hostname(headers) } else { None };
        let mapped;
        let (api_id, raw_path, ctx, stage, snapshot, current_api) = {
            let db = store.lock()?;
            let (api_id, raw_path, stage) = if let Some(path) = direct {
                let (id, raw) = path.split_once('/').map(|(id,_)|(id,&path[id.len()..])).unwrap_or((path,"/"));
                let first = percent_encoding::percent_decode_str(raw[1..].split('/').next().unwrap_or_default()).decode_utf8().map_err(|_|invalid("Invalid path"))?;
                let stage = match resource(&db,id,"stages",&first) { Ok(v)=>v, Err(e) if !floci && e.status == StatusCode::NOT_FOUND => resource(&db,id,"stages","$default")?, Err(e)=>return Err(e) };
                (id,raw,stage)
            } else {
                mapped = domains::resolve(&db,domain.ok_or_else(missing)?,uri.path())?;
                (mapped.0.as_str(),mapped.2.as_str(),resource(&db,&mapped.0,"stages",&mapped.1)?)
            };
            let row: (String,String,String) = db.query_row("SELECT account,region,document FROM apigateway_apis WHERE id=?1",[api_id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?.ok_or_else(missing)?;
            let current_api: Value = serde_json::from_str(&row.2)?;
            if domain.is_none() && current_api["disableExecuteApiEndpoint"] == true {
                return Err(failure(StatusCode::FORBIDDEN,"Forbidden"));
            }
            if current_api["protocolType"] == "WEBSOCKET" {
                let stage_name = required(&stage, "stageName")?;
                let path = if domain.is_some() {
                    raw_path
                } else {
                    raw_path[1..].split_once('/').map_or("", |(_, path)| path)
                };
                if let Some(id) = path.trim_start_matches('/').strip_prefix("@connections/") {
                    drop(db);
                    return connections::manage(&store.gateway_connections, api_id, stage_name, id, method, body);
                }
            }
            let deployment = stage["deploymentId"].as_str().ok_or_else(missing)?;
            let snapshot: String = db.query_row("SELECT snapshot FROM apigateway_resources WHERE api=?1 AND kind='deployments' AND id=?2",params![api_id,deployment],|r|r.get(0)).optional()?.ok_or_else(missing)?;
            (api_id,raw_path,Context{account:row.0,region:row.1,endpoint:endpoint.into(),identity:None,access_key:String::new()},stage,serde_json::from_str::<Value>(&snapshot)?,current_api)
        };
        if current_api["protocolType"] == "WEBSOCKET" {
            let (upgrade, owner) = socket.ok_or_else(|| failure(StatusCode::UPGRADE_REQUIRED, "Expected WebSocket upgrade"))?;
            return websocket::open(upgrade, snapshot, &stage, uri, headers, peer, owner, ctx,
                #[cfg(feature = "lambda")] runtimes,
                #[cfg(feature = "discovery")] services).await;
        }
        let raw_path = if floci && stage["stageName"] == "$default" {
            raw_path[1..].find('/').map(|i| &raw_path[i+1..]).unwrap_or("/")
        } else { raw_path };
        let route_path = if domain.is_some() || stage["stageName"] == "$default" { raw_path } else { raw_path[1..].find('/').map(|i|&raw_path[i+1..]).unwrap_or("/") };
        let cors = snapshot["api"].get("corsConfiguration");
        if *method == Method::OPTIONS && headers.contains_key("access-control-request-method") && let Some(cors) = cors {
            let mut response = StatusCode::NO_CONTENT.into_response();
            cors_headers(&mut response, cors, headers, true);
            return Ok(response);
        }
        let (route,parameters) = select_route(snapshot["routes"].as_array().ok_or_else(missing)?,method,route_path)?.ok_or_else(missing)?;
        if let Err(error) = throttle(store, api_id, &stage, route) {
            let mut response = error_response(error);
            if let Some(cors) = cors { cors_headers(&mut response, cors, headers, false); }
            return Ok(response);
        }
        let mut request = Request{ctx,domain,api:api_id.into(),stage,route:route.clone(),parameters,authorization:None,raw_path,route_path,peer,method,uri,headers,body,id:id.clone()};
        if route["authorizationType"] == "JWT" || route["authorizationType"] == "CUSTOM" {
            let config = snapshot["authorizers"].as_array().and_then(|values| values.iter().find(|v|v["authorizerId"]==route["authorizerId"])).ok_or_else(||failure(StatusCode::INTERNAL_SERVER_ERROR,"Authorizer is unavailable"))?;
            let result = if route["authorizationType"] == "JWT" {
                authorizers::authorize(store,&request.ctx,config,route,headers,uri,
                    #[cfg(feature="discovery")] services).await
            } else {
                authorizer::authorize(store,#[cfg(feature="lambda")] runtimes,&request,config,
                    #[cfg(feature="discovery")] services).await
            };
            match result {
                Ok(value) => request.authorization = Some(value),
                Err(error) => {let mut response=error_response(error); if let Some(cors)=cors {cors_headers(&mut response,cors,headers,false);} return Ok(response);}
            }
        }
        let target = route["target"].as_str().and_then(|v|v.strip_prefix("integrations/")).ok_or_else(||failure(StatusCode::INTERNAL_SERVER_ERROR,"Internal Server Error"))?;
        let integration = snapshot["integrations"].as_array().and_then(|v|v.iter().find(|v|v["integrationId"]==target)).ok_or_else(||failure(StatusCode::INTERNAL_SERVER_ERROR,"Internal Server Error"))?;
        let mut integration = integration.clone();
        let mut target = required(&integration,"integrationUri")?.to_owned();
        if let Some(vars) = request.stage["stageVariables"].as_object() { for (key,value) in vars { target = target.replace(&format!("${{stageVariables.{key}}}"),value.as_str().expect("stage variable")); } }
        if target.contains("${stageVariables.") { return Err(failure(StatusCode::INTERNAL_SERVER_ERROR,"Unresolved stage variable")); }
        integration["integrationUri"] = json!(target);
        let timeout = Duration::from_millis(integration["timeoutInMillis"].as_u64().unwrap_or(30000));
        let result = tokio::time::timeout(timeout, async {
            match integration["integrationType"].as_str() {
                Some("HTTP_PROXY") => {
                    let mut root = None;
                    if integration["connectionType"] == "VPC_LINK" {
                        let (target, authority) = vpc_links::target(store, #[cfg(feature = "ecs")] tasks, &request.ctx, &integration, #[cfg(feature = "discovery")] services).await.map_err(|_|gateway())?;
                        root = authority;
                        let path = if integration["requestParameters"]["overwrite:path"] == "$request.path" { request.route_path } else { request.raw_path };
                        integration["integrationUri"] = json!(format!("{target}{path}"));
                    }
                    proxy::invoke(store,&request,&integration,root.as_deref()).await
                },
                Some("AWS_PROXY") => {
                    lambda::invoke(store,#[cfg(feature="lambda")] runtimes,&request,&integration,
                        #[cfg(feature="discovery")] services).await
                }
                _ => Err(failure(StatusCode::NOT_IMPLEMENTED,"Unsupported integration")),
            }
        }).await.unwrap_or_else(|_|Err(failure(StatusCode::GATEWAY_TIMEOUT,"Endpoint request timed out")));
        let mut response = result.unwrap_or_else(error_response);
        if let Some(cors) = cors { cors_headers(&mut response,cors,headers,false); }
        Ok(response)
    }.await;
    let mut response = result.unwrap_or_else(error_response);
    response
        .headers_mut()
        .insert("apigw-requestid", id.parse().expect("UUID"));
    if *method == Method::HEAD {
        *response.body_mut() = axum::body::Body::empty();
    }
    response
}
fn throttle(store: &Store, api: &str, stage: &Value, route: &Value) -> Result<(), Error> {
    let key = required(route, "routeKey")?;
    let defaults = &stage["defaultRouteSettings"];
    let settings = &stage["routeSettings"][key];
    let burst = settings.get("throttlingBurstLimit").or_else(|| defaults.get("throttlingBurstLimit"));
    let rate = settings.get("throttlingRateLimit").or_else(|| defaults.get("throttlingRateLimit"));
    if burst.is_none() && rate.is_none() {
        return Ok(());
    }
    let burst = burst.and_then(Value::as_f64).unwrap_or(5000.0);
    let rate = rate.and_then(Value::as_f64).unwrap_or(10000.0);
    let stage = required(stage, "stageName")?;
    let millis = chrono::Utc::now().timestamp_millis();
    let db = store.lock()?;
    let saved: Option<(f64, i64)> = db.query_row(
        "SELECT tokens,updated FROM apigateway_throttle WHERE api=?1 AND stage=?2 AND route=?3",
        params![api, stage, key], |r| Ok((r.get(0)?, r.get(1)?)),
    ).optional()?;
    let tokens = saved.map(|(tokens, at)| {
        (tokens + millis.saturating_sub(at).max(0) as f64 * rate / 1000.0).min(burst)
    }).unwrap_or(burst);
    if tokens < 1.0 {
        let mut error = Error::new("TooManyRequestsException", "Too Many Requests");
        error.status = StatusCode::TOO_MANY_REQUESTS;
        return Err(error);
    }
    db.execute(
        "INSERT INTO apigateway_throttle(api,stage,route,tokens,updated) VALUES(?1,?2,?3,?4,?5) ON CONFLICT(api,stage,route) DO UPDATE SET tokens=excluded.tokens,updated=excluded.updated",
        params![api, stage, key, tokens - 1.0, millis],
    )?;
    Ok(())
}
fn failure(status: StatusCode, message: &str) -> Error {
    let mut e = Error::new("GatewayException", message);
    e.status = status;
    e
}
fn gateway() -> Error {
    failure(StatusCode::BAD_GATEWAY, "Internal Server Error")
}

// Literal segments outrank variables, which outrank greedy variables. A verb outranks ANY.
#[allow(clippy::type_complexity)] // The selected route and its extracted path parameters.
fn select_route<'a>(
    routes: &'a [Value],
    method: &Method,
    path: &str,
) -> Result<Option<(&'a Value, BTreeMap<String, String>)>, Error> {
    let segments = path
        .split('/')
        .map(|v| {
            percent_encoding::percent_decode_str(v)
                .decode_utf8()
                .map(|v| v.into_owned())
                .map_err(|_| invalid("Invalid path"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let mut selected = None;
    let mut best = Vec::new();
    for route in routes {
        let key = required(route, "routeKey")?;
        if key == "$default" {
            if selected.is_none() {
                selected = Some((route, BTreeMap::new()));
            }
            continue;
        }
        let (verb, pattern) = key
            .split_once(' ')
            .ok_or_else(|| invalid("Invalid route"))?;
        if verb != "ANY" && verb != method.as_str() {
            continue;
        }
        let parts = pattern.split('/').collect::<Vec<_>>();
        let mut score = Vec::new();
        let mut params = BTreeMap::new();
        let mut matched = true;
        let mut greedy = false;
        for (i, part) in parts.iter().enumerate() {
            let Some(segment) = segments.get(i) else {
                matched = false;
                break;
            };
            if let Some(name) = part.strip_prefix('{').and_then(|v| v.strip_suffix('}')) {
                if let Some(name) = name.strip_suffix('+') {
                    if segment.is_empty() && i + 1 == segments.len() {
                        matched = false;
                        break;
                    }
                    params.insert(name.into(), segments[i..].join("/"));
                    score.push(1);
                    greedy = true;
                    break;
                }
                if segment.is_empty() {
                    matched = false;
                    break;
                }
                params.insert(name.into(), segment.clone());
                score.push(2);
            } else if *part == segment {
                score.push(3);
            } else {
                matched = false;
                break;
            }
        }
        if !matched || (!greedy && parts.len() != segments.len()) {
            continue;
        }
        score.push(if verb == "ANY" { 0 } else { 1 });
        if score > best {
            best = score;
            selected = Some((route, params));
        }
    }
    Ok(selected)
}
fn cors_headers(response: &mut Response, cors: &Value, headers: &HeaderMap, preflight: bool) {
    for key in [
        "access-control-allow-origin",
        "access-control-allow-credentials",
        "access-control-allow-methods",
        "access-control-allow-headers",
        "access-control-max-age",
        "access-control-expose-headers",
    ] {
        response.headers_mut().remove(key);
    }
    let Some(origin) = headers.get("origin").and_then(|v| v.to_str().ok()) else {
        return;
    };
    let Some(allowed) = cors["allowOrigins"].as_array().and_then(|values| {
        values.iter().filter_map(Value::as_str).find(|v| {
            *v == "*"
                || *v == origin
                || (*v == "http://*" && origin.starts_with("http://"))
                || (*v == "https://*" && origin.starts_with("https://"))
        })
    }) else {
        return;
    };
    response.headers_mut().insert(
        "access-control-allow-origin",
        if allowed == "*" { "*" } else { origin }
            .parse()
            .expect("origin header"),
    );
    if cors["allowCredentials"] == true {
        response.headers_mut().insert(
            "access-control-allow-credentials",
            "true".parse().expect("header"),
        );
    }
    for (key, header) in if preflight {
        vec![
            ("allowMethods", "access-control-allow-methods"),
            ("allowHeaders", "access-control-allow-headers"),
        ]
    } else {
        vec![("exposeHeaders", "access-control-expose-headers")]
    } {
        if let Some(values) = cors[key].as_array() {
            let value = values
                .iter()
                .filter_map(Value::as_str)
                .collect::<Vec<_>>()
                .join(",");
            if let Ok(value) = value.parse() {
                response.headers_mut().insert(header, value);
            }
        }
    }
    if preflight && let Some(age) = cors["maxAge"].as_u64() {
        response.headers_mut().insert(
            "access-control-max-age",
            age.to_string().parse().expect("age"),
        );
    }
}
