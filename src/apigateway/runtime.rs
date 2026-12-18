use super::*;
mod authorizer;
mod aws;
mod cognito;
mod compression;
mod lambda_backend;
mod lambda_custom;
mod mapping;
mod request_validation;
mod template;
use base64::engine::general_purpose::STANDARD;
use std::{collections::BTreeMap, net::SocketAddr, time::Duration};
const LIMIT: usize = 10 * 1024 * 1024;

pub fn is_invocation(uri: &Uri, headers: &HeaderMap) -> bool {
    uri.path().starts_with("/_aws/apigateway-rest/")
        || uri.path().starts_with("/restapis/")
            && uri.path().split('/').nth(4) == Some("_user_request_")
        || execute_host(headers).is_some()
}
fn execute_host(headers: &HeaderMap) -> Option<(&str, &str)> {
    let host = headers.get("host")?.to_str().ok()?.split(':').next()?;
    let (api, rest) = host.split_once(".execute-api.")?;
    let region = rest
        .strip_suffix(".amazonaws.com")
        .or_else(|| rest.strip_suffix(".amazonaws.com.cn"))?;
    (!api.is_empty() && !region.is_empty()).then_some((api, region))
}
fn location<'a>(uri: &'a Uri, headers: &'a HeaderMap) -> Result<(&'a str, String, &'a str), Error> {
    let (aid, path) = if let Some(path) = uri.path().strip_prefix("/_aws/apigateway-rest/")
        .or_else(|| uri.path().strip_prefix("/execute-api/")) {
        path.split_once('/').ok_or_else(forbidden)?
    } else if let Some(path) = uri.path().strip_prefix("/restapis/") {
        let (aid, path) = path.split_once('/').ok_or_else(forbidden)?;
        let (stage, path) = path.split_once("/_user_request_").ok_or_else(forbidden)?;
        return Ok((
            aid,
            decode(stage)?,
            if path.is_empty() { "/" } else { path },
        ));
    } else {
        let (aid, _) = execute_host(headers).ok_or_else(forbidden)?;
        (aid, uri.path().trim_start_matches('/'))
    };
    let (stage, path) = path
        .split_once('/')
        .map(|(stage, _)| (stage, &path[stage.len()..]))
        .unwrap_or((path, "/"));
    Ok((aid, decode(stage)?, path))
}
fn failure(status: StatusCode, message: &str) -> Error {
    let mut e = Error::new("GatewayException", message);
    e.status = status;
    e
}
fn forbidden() -> Error {
    failure(StatusCode::FORBIDDEN, "Missing Authentication Token")
}
fn gateway() -> Error {
    failure(StatusCode::BAD_GATEWAY, "Internal server error")
}
#[allow(clippy::too_many_arguments)]
pub async fn invoke(
    store: &Store,
    #[cfg(feature = "sqs")] messages: &tokio::sync::Notify,
    #[cfg(feature = "lambda")] runtimes: &std::sync::Arc<crate::lambda::Runtimes>,
    endpoint: &str,
    peer: SocketAddr,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: Bytes,
) -> Response {
    invoke_discovered(store, #[cfg(feature = "sqs")] messages, #[cfg(feature = "lambda")] runtimes,
        endpoint, peer, method, uri, headers, body, None, #[cfg(feature = "discovery")] None).await
}

#[allow(clippy::too_many_arguments)]
pub async fn invoke_discovered(
    store: &Store,
    #[cfg(feature = "sqs")] messages: &tokio::sync::Notify,
    #[cfg(feature = "lambda")] runtimes: &std::sync::Arc<crate::lambda::Runtimes>,
    endpoint: &str,
    peer: SocketAddr,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: Bytes,
    rule: Option<(String, String, String)>,
    #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
) -> Response {
    let request_id = uuid::Uuid::new_v4().to_string();
    let mut gateway_responses = Vec::new();
    let result=async{
        if body.len()>LIMIT{return Err(failure(StatusCode::PAYLOAD_TOO_LARGE,"Request exceeds 10 MiB"));}
        let mut decoded_headers = headers.clone();
        let body = compression::request(body, &mut decoded_headers)?;
        let headers = &decoded_headers;
        let (aid,stage_name,path) = match &rule {
            Some((api, stage, path)) => (api.as_str(), stage.clone(), path.as_str()),
            None => location(uri,headers)?,
        };
        let (ctx,stage,snapshot,disabled)={
            let db=store.lock()?;
            let row:(String,String,bool)=db.query_row("SELECT account,region,disabled FROM rest_gateway_apis WHERE id=?1",[aid],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?.ok_or_else(forbidden)?;
            if execute_host(headers).is_some_and(|(_,region)|region!=row.1){return Err(forbidden());}
            let stage=resource(&db,aid,"stages",&stage_name).map_err(|_|forbidden())?;
            let raw:String=db.query_row("SELECT snapshot FROM rest_gateway_resources WHERE api=?1 AND kind='deployments' AND id=?2",params![aid,required(&stage,"deploymentId")?],|r|r.get(0)).optional()?.ok_or_else(forbidden)?;
            (Context{account:row.0,region:row.1,endpoint:endpoint.into(),identity:None,access_key:String::new()},stage,serde_json::from_str::<Value>(&raw)?,row.2)
        };
        if disabled && rule.is_none(){return Err(failure(StatusCode::FORBIDDEN,"Forbidden"));}
        let (node,parameters)=select(snapshot["resources"].as_array().ok_or_else(gateway)?,path)?.ok_or_else(forbidden)?;
        let defined=node["resourceMethods"].get(method.as_str()).or_else(||node["resourceMethods"].get("ANY")).ok_or_else(forbidden)?;
        let mut request=Request{ctx,aid,stage:&stage,node,parameters:&parameters,path,peer,method,uri,headers,body,id:&request_id,authorization:None,api_key:None};
        if matches!(defined["authorizationType"].as_str(),Some("CUSTOM"|"COGNITO_USER_POOLS")) {
            let config=snapshot["authorizers"].as_array().and_then(|v|v.iter().find(|v|v["id"]==defined["authorizerId"]))
                .ok_or_else(||failure(StatusCode::INTERNAL_SERVER_ERROR,"Authorizer is unavailable"))?;
            if defined["authorizationType"]=="COGNITO_USER_POOLS" {
                request.authorization=Some(cognito::authorize(store,&request,config,defined,#[cfg(feature="discovery")] services).await?);
            } else {
                request.authorization=Some(authorizer::authorize(store,#[cfg(feature="lambda")] runtimes,&request,config,
                    #[cfg(feature="discovery")] services).await?);
            }
        }
        request.api_key=usage::admit(store,&request,defined,snapshot["api"]["apiKeySource"].as_str().unwrap_or("HEADER"))?;
        gateway_responses = resources(&*store.lock()?, aid, "gatewayresponses")?;
        request_validation::validate(&request,defined,&snapshot)?;
        let integration=defined.get("methodIntegration").ok_or_else(gateway)?;
        let response = if integration["type"]=="MOCK" {mapping::mock(&request,&snapshot["api"],defined,integration)} else {
        let mut target=required(integration,"uri")?.to_owned();
        for (key,value) in stage["variables"].as_object().expect("variables") {target=target.replace(&format!("${{stageVariables.{key}}}"),value.as_str().expect("variable"));}
        if target.contains("${stageVariables."){return Err(gateway());}
        let timeout=Duration::from_millis(integration["timeoutInMillis"].as_u64().unwrap_or(29000));
        tokio::time::timeout(timeout,async{
            match integration["type"].as_str(){
                Some("HTTP_PROXY"|"HTTP")=>http(store,&request,&snapshot["api"],defined,integration,target).await,
                Some("AWS") if target.split(':').nth(4)==Some("lambda")=>{
                    lambda_custom::invoke(store,#[cfg(feature="lambda")] runtimes,&request,&snapshot["api"],defined,integration,&target,
                        #[cfg(feature="discovery")] services).await
                }
                Some("AWS")=>{
                    aws::invoke(store,#[cfg(feature="sqs")] messages,&request,&snapshot["api"],defined,integration,&target,
                        #[cfg(feature="discovery")] services).await
                }
                Some("AWS_PROXY")=>{
                    lambda(store,#[cfg(feature="lambda")] runtimes,&request,&snapshot["api"],&target,
                        #[cfg(feature="discovery")] services).await
                }
                _=>Err(gateway()),
            }
        }).await.unwrap_or_else(|_|Err(failure(StatusCode::GATEWAY_TIMEOUT,"Endpoint request timed out")))
        }?;
        compression::response(response, method, headers, snapshot["api"]["minimumCompressionSize"].as_u64()).await
    }.await;
    let mut response = result.unwrap_or_else(|error| responses::render(error, &gateway_responses, &request_id));
    response
        .headers_mut()
        .insert("x-amzn-requestid", request_id.parse().expect("UUID"));
    if *method == Method::HEAD {
        *response.body_mut() = axum::body::Body::empty();
    }
    response
}
pub(super) struct Request<'a> {
    api_key: Option<Value>,
    #[cfg_attr(not(feature = "lambda"), allow(dead_code))]
    pub(super) ctx: Context,
    #[cfg_attr(not(feature = "lambda"), allow(dead_code))]
    pub(super) authorization: Option<Value>,
    #[cfg_attr(not(feature = "lambda"), allow(dead_code))]
    pub(super) aid: &'a str,
    pub(super) stage: &'a Value,
    #[cfg_attr(not(feature = "lambda"), allow(dead_code))]
    pub(super) node: &'a Value,
    parameters: &'a BTreeMap<String, (String, String)>,
    #[cfg_attr(not(feature = "lambda"), allow(dead_code))]
    path: &'a str,
    peer: SocketAddr,
    pub(super) method: &'a Method,
    uri: &'a Uri,
    pub(super) headers: &'a HeaderMap,
    body: Bytes,
    #[cfg_attr(not(feature = "lambda"), allow(dead_code))]
    id: &'a str,
}
#[allow(clippy::type_complexity)]
fn select<'a>(
    nodes: &'a [Value],
    path: &str,
) -> Result<Option<(&'a Value, BTreeMap<String, (String, String)>)>, Error> {
    let raw = path.trim_start_matches('/').split('/').collect::<Vec<_>>();
    let decoded = raw
        .iter()
        .map(|s| decode(s))
        .collect::<Result<Vec<_>, _>>()?;
    let mut selected = None;
    let mut best = Vec::new();
    for node in nodes {
        let pattern = required(node, "path")?
            .trim_start_matches('/')
            .split('/')
            .collect::<Vec<_>>();
        let mut score = Vec::new();
        let mut parameters = BTreeMap::new();
        let mut matches = true;
        let mut greedy = false;
        for (i, part) in pattern.iter().enumerate() {
            let Some(segment) = decoded.get(i) else {
                matches = false;
                break;
            };
            if let Some(name) = part.strip_prefix('{').and_then(|v| v.strip_suffix('}')) {
                if let Some(name) = name.strip_suffix('+') {
                    if segment.is_empty() && i + 1 == raw.len() {
                        matches = false;
                        break;
                    }
                    parameters.insert(name.into(), (decoded[i..].join("/"), raw[i..].join("/")));
                    score.push(1);
                    greedy = true;
                    break;
                }
                if segment.is_empty() {
                    matches = false;
                    break;
                }
                parameters.insert(name.into(), (segment.clone(), raw[i].into()));
                score.push(2);
            } else if *part == segment {
                score.push(3);
            } else {
                matches = false;
                break;
            }
        }
        if matches && (greedy || pattern.len() == raw.len()) && (selected.is_none() || score > best)
        {
            best = score;
            selected = Some((node, parameters));
        }
    }
    Ok(selected)
}
fn mapped(request: &Request<'_>, source: &str, raw_path: bool) -> Option<String> {
    if let Some(name) = source.strip_prefix("method.request.path.") {
        return request
            .parameters
            .get(name)
            .map(|v| if raw_path { v.1.clone() } else { v.0.clone() });
    }
    if let Some(name) = source.strip_prefix("method.request.header.") {
        return request
            .headers
            .get(name)
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
    }
    if let Some(name) = source.strip_prefix("method.request.querystring.") {
        return url::form_urlencoded::parse(request.uri.query().unwrap_or_default().as_bytes())
            .filter(|(k, _)| k == name)
            .last()
            .map(|(_, v)| v.into_owned());
    }
    if let Some(name) = source.strip_prefix("context.authorizer.") {
        let authorization = request.authorization.as_ref()?;
        let value = if let Some(claim) = name.strip_prefix("claims.") {
            &authorization["context"]["claims"][claim]
        } else if name == "principalId" {
            &authorization["principalId"]
        } else {
            &authorization["context"][name]
        };
        return match value {
            Value::String(v) => Some(v.clone()),
            Value::Bool(_) | Value::Number(_) => Some(value.to_string()),
            _ => None,
        };
    }
    if let Some(name) = source.strip_prefix("stageVariables.") {
        return request.stage["variables"][name].as_str().map(str::to_owned);
    }
    source
        .strip_prefix('\'')
        .and_then(|v| v.strip_suffix('\''))
        .map(str::to_owned)
}
fn integration_request(
    request: &Request<'_>,
    api: &Value,
    integration: &Value,
    mut target: String,
) -> Result<(Method, url::Url, HeaderMap, Bytes), Error> {
    let proxy = integration["type"] == "HTTP_PROXY";
    let body = if proxy {
        request.body.clone()
    } else {
        Bytes::from(mapping::request_body(request, api, integration)?)
    };
    let mut headers = HeaderMap::new();
    for (key, value) in request.headers {
        if (proxy || key == "content-type")
            && key != "host"
            && !crate::gateway::hop_header(key.as_str(), request.headers)
        {
            headers.append(key.clone(), value.clone());
        }
    }
    if !proxy {
        headers
            .entry("content-type")
            .or_insert("application/json".parse().expect("content type"));
    }
    let mut query_mappings = Vec::new();
    for (key, source) in integration["requestParameters"]
        .as_object()
        .into_iter()
        .flatten()
    {
        let source = source.as_str().expect("mapping");
        if let Some(name) = key.strip_prefix("integration.request.path.") {
            let value = mapped(request, source, true).ok_or_else(gateway)?;
            let encoded = if source.starts_with("method.request.path.") {
                value
            } else {
                percent_encoding::utf8_percent_encode(&value, percent_encoding::NON_ALPHANUMERIC)
                    .to_string()
            };
            target = target.replace(&format!("{{{name}}}"), &encoded);
        } else if let Some(name) = key.strip_prefix("integration.request.querystring.") {
            query_mappings.push((name, mapped(request, source, false)));
        } else if let Some(name) = key.strip_prefix("integration.request.header.") {
            let name =
                axum::http::HeaderName::from_bytes(name.as_bytes()).map_err(|_| gateway())?;
            if let Some(value) = mapped(request, source, false) {
                headers.insert(name, value.parse().map_err(|_| gateway())?);
            } else {
                headers.remove(name);
            }
        }
    }
    if target.contains('{') || target.contains('}') {
        return Err(gateway());
    }
    let mut target = url::Url::parse(&target).map_err(|_| gateway())?;
    if proxy && let Some(query) = request.uri.query() {
        let query = target
            .query()
            .map(|base| format!("{base}&{query}"))
            .unwrap_or_else(|| query.into());
        target.set_query(Some(&query));
    }
    if !query_mappings.is_empty() {
        let mut query = target
            .query_pairs()
            .map(|(k, v)| (k.into_owned(), v.into_owned()))
            .collect::<Vec<_>>();
        for (key, value) in query_mappings {
            query.retain(|(k, _)| k != key);
            if let Some(value) = value {
                query.push((key.into(), value));
            }
        }
        target.query_pairs_mut().clear().extend_pairs(query);
    }
    let method = if integration["httpMethod"] == "ANY" {
        request.method.clone()
    } else {
        Method::from_bytes(required(integration, "httpMethod")?.as_bytes())
            .map_err(|_| gateway())?
    };
    headers.insert(
        "x-forwarded-for",
        request.peer.ip().to_string().parse().expect("IP"),
    );
    headers.insert("x-forwarded-proto", "http".parse().expect("protocol"));
    headers.insert("via", "1.1 AmazonAPIGateway".parse().expect("via"));
    Ok((method, target, headers, body))
}
async fn http(
    store: &Store,
    request: &Request<'_>,
    api: &Value,
    method_definition: &Value,
    integration: &Value,
    target: String,
) -> Result<Response, Error> {
    let (method, target, headers, body) = integration_request(request, api, integration, target)?;
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none());
    let (client, target, headers) = if integration["connectionType"] == "VPC_LINK" {
        #[cfg(not(feature = "elbv2"))]
        {
            let _ = store;
            return Err(gateway());
        }
        #[cfg(feature = "elbv2")]
        {
            let (mut target, mut headers) = (target, headers);
            let client = private::route(store, &request.ctx, request.stage, integration, client, &mut target, &mut headers)
                .map_err(|_| gateway())?;
            (client, target, headers)
        }
    } else {
        (client, target, headers)
    };
    let client = client.build().map_err(|_| gateway())?;
    let response =
        crate::gateway::forward(client.request(method, target).headers(headers).body(body)).await?;
    if integration["type"] == "HTTP_PROXY" {
        return Ok(response);
    }
    let (parts, body) = response.into_parts();
    let body = axum::body::to_bytes(body, LIMIT)
        .await
        .map_err(|_| gateway())?;
    let mut response = mapping::respond(
        request,
        api,
        method_definition,
        integration,
        &body,
        &parts.headers,
        Some(parts.status.as_str()),
    )?;
    if parts.headers.contains_key("content-encoding") {
        response
            .extensions_mut()
            .insert(compression::BackendEncoded);
    }
    Ok(response)
}
fn binary(api: &Value, media: &str) -> bool {
    let media = media.split(';').next().unwrap_or_default().trim();
    api["binaryMediaTypes"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .any(|pattern| {
            pattern == "*/*"
                || pattern.eq_ignore_ascii_case(media)
                || pattern.strip_suffix('*').is_some_and(|prefix| {
                    media
                        .to_ascii_lowercase()
                        .starts_with(&prefix.to_ascii_lowercase())
                })
        })
}
async fn lambda(
    store: &Store,
    #[cfg(feature = "lambda")] runtimes: &std::sync::Arc<crate::lambda::Runtimes>,
    request: &Request<'_>,
    api: &Value,
    target: &str,
    #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
) -> Result<Response, Error> {
    let mut event = event(request)?;
    let encoded = binary(
        api,
        request
            .headers
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default(),
    );
    let body = if request.body.is_empty() {
        Value::Null
    } else if encoded {
        json!(STANDARD.encode(&request.body))
    } else {
        json!(std::str::from_utf8(&request.body).map_err(|_| failure(
            StatusCode::BAD_REQUEST,
            "Configure binaryMediaTypes for non-UTF-8 requests"
        ))?)
    };
    event["body"] = body;
    event["isBase64Encoded"] = json!(encoded);
    if event.to_string().len() > 6 * 1024 * 1024 {
        return Err(failure(
            StatusCode::PAYLOAD_TOO_LARGE,
            "Lambda invocation exceeds 6 MiB",
        ));
    }
    let output = lambda_backend::invoke(
        store, #[cfg(feature = "lambda")] runtimes, request, &request.ctx,
        &json!({"FunctionName":validation::lambda_arn(target)?,"Payload":event}),
        #[cfg(feature = "discovery")] services,
    ).await.map_err(|error| {
        tracing::warn!(%error,"REST API Lambda invocation failed");
        if error.status == StatusCode::NOT_IMPLEMENTED && error.code == "GatewayException" { error } else { gateway() }
    })?;
    if output.get("FunctionError").is_some() {
        return Err(gateway());
    }
    let mut payload = output["Payload"].clone();
    let accept = request
        .headers
        .get("accept")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .split(',')
        .next()
        .unwrap_or_default();
    if payload["isBase64Encoded"] == true && !binary(api, accept) {
        payload["isBase64Encoded"] = json!(false);
    }
    crate::gateway::lambda_response(&payload, "1.0")
}
fn event(request: &Request<'_>) -> Result<Value, Error> {
    let mut headers = BTreeMap::<String, Vec<String>>::new();
    for name in request.headers.keys() {
        headers.insert(
            name.to_string(),
            request
                .headers
                .get_all(name)
                .iter()
                .map(|v| String::from_utf8_lossy(v.as_bytes()).into_owned())
                .collect(),
        );
    }
    headers.insert(
        "x-forwarded-for".into(),
        vec![request.peer.ip().to_string()],
    );
    headers.insert("x-forwarded-proto".into(), vec!["http".into()]);
    let mut query = BTreeMap::<String, Vec<String>>::new();
    for (key, value) in
        url::form_urlencoded::parse(request.uri.query().unwrap_or_default().as_bytes())
    {
        query
            .entry(key.into_owned())
            .or_default()
            .push(value.into_owned());
    }
    let now = chrono::Utc::now();
    let path = decode(request.path)?;
    let mut event = json!({"resource":request.node["path"],"path":path,"httpMethod":request.method.as_str(),"headers":headers.iter().map(|(k,v)|(k,v.last())).collect::<BTreeMap<_,_>>(),"multiValueHeaders":headers,"queryStringParameters":if query.is_empty(){Value::Null}else{json!(query.iter().map(|(k,v)|(k,v.last())).collect::<BTreeMap<_,_>>())},"multiValueQueryStringParameters":if query.is_empty(){Value::Null}else{json!(query)},"pathParameters":if request.parameters.is_empty(){Value::Null}else{json!(request.parameters.iter().map(|(k,v)|(k,&v.0)).collect::<BTreeMap<_,_>>())},"stageVariables":if request.stage["variables"].as_object().is_none_or(|v|v.is_empty()){Value::Null}else{request.stage["variables"].clone()},"requestContext":{"accountId":request.ctx.account,"apiId":request.aid,"resourceId":request.node["id"],"resourcePath":request.node["path"],"stage":request.stage["stageName"],"path":format!("/{}{}",request.stage["stageName"].as_str().unwrap_or_default(),path),"httpMethod":request.method.as_str(),"protocol":"HTTP/1.1","requestId":request.id,"extendedRequestId":request.id,"requestTime":now.format("%d/%b/%Y:%H:%M:%S %z").to_string(),"requestTimeEpoch":now.timestamp_millis(),"identity":{"sourceIp":request.peer.ip().to_string(),"userAgent":request.headers.get("user-agent").and_then(|v|v.to_str().ok())}}});
    if let Some(key) = &request.api_key {
        for (name, value) in key.as_object().expect("identity") {
            event["requestContext"]["identity"][name] = value.clone();
        }
    }
    if let Some(authorization) = &request.authorization {
        event["requestContext"]["authorizer"] = authorization["context"].clone();
        if let Some(principal) = authorization.get("principalId") {
            event["requestContext"]["authorizer"]["principalId"] = principal.clone();
        }
    }
    Ok(event)
}
