use super::*;
use base64::engine::general_purpose::STANDARD;

pub(super) async fn invoke(
    store: &Store,
    #[cfg(feature = "lambda")] runtimes: &std::sync::Arc<crate::lambda::Runtimes>,
    request: &Request<'_>,
    integration: &Value,
    #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
) -> Result<Response, Error> {
    let version = integration["payloadFormatVersion"]
        .as_str()
        .unwrap_or("1.0");
    let event = event(request, version);
    if event.to_string().len() > 6 * 1024 * 1024 {
        return Err(failure(
            StatusCode::PAYLOAD_TOO_LARGE,
            "Lambda invocation exceeds 6 MiB",
        ));
    }
    let arn = validation::lambda_arn(required(integration, "integrationUri")?)?;
    let output = invoke_function(store, #[cfg(feature = "lambda")] runtimes, request,
        &json!({"FunctionName":arn,"Payload":event}), #[cfg(feature = "discovery")] services,
    ).await.map_err(|error| {
        tracing::warn!(%error,"API Gateway Lambda integration failed");
        if error.status == StatusCode::NOT_IMPLEMENTED && error.code == "GatewayException" { error } else { gateway() }
    })?;
    if output.get("FunctionError").is_some() {
        return Err(gateway());
    }
    crate::gateway::lambda_response(&output["Payload"], version)
}
pub(super) async fn invoke_function(
    store: &Store,
    #[cfg(feature = "lambda")] runtimes: &std::sync::Arc<crate::lambda::Runtimes>,
    request: &Request<'_>,
    input: &Value,
    #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
) -> Result<Value, Error> {
    #[cfg(all(not(feature = "lambda"), feature = "discovery"))]
    if services.is_none() {
        return Err(failure(
            StatusCode::NOT_IMPLEMENTED,
            "Lambda module is disabled",
        ));
    }
    let local = local_lambda(&*store.lock()?, &request.api)?;
    crate::gateway::invoke_lambda(store, #[cfg(feature = "lambda")] runtimes,
        local, &request.id, &request.ctx, input, #[cfg(feature = "discovery")] services).await
}

type Parameters = BTreeMap<String, Vec<String>>;

fn parameters(input: &HeaderMap, uri: &Uri, peer: SocketAddr, endpoint: &url::Url) -> (Parameters, Parameters) {
    let mut headers = BTreeMap::<String, Vec<String>>::new();
    for name in input.keys() {
        headers.insert(
            name.to_string(),
            input
                .get_all(name)
                .iter()
                .map(|v| String::from_utf8_lossy(v.as_bytes()).into_owned())
                .collect(),
        );
    }
    headers.insert(
        "x-forwarded-for".into(),
        vec![peer.ip().to_string()],
    );
    headers.insert("x-forwarded-proto".into(), vec![endpoint.scheme().into()]);
    headers.insert(
        "x-forwarded-port".into(),
        vec![endpoint.port_or_known_default().unwrap_or(80).to_string()],
    );
    let mut query = BTreeMap::<String, Vec<String>>::new();
    for (key, value) in
        url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
    {
        query
            .entry(key.into_owned())
            .or_default()
            .push(value.into_owned());
    }
    (headers, query)
}

pub(super) fn handshake(headers: &HeaderMap, uri: &Uri, peer: SocketAddr, endpoint: &str) -> Value {
    let (headers, query) = parameters(headers, uri, peer, &url::Url::parse(endpoint).expect("endpoint"));
    let mut event = json!({"headers":headers.iter().map(|(k,v)|(k,v.last())).collect::<BTreeMap<_,_>>(),"multiValueHeaders":headers});
    if !query.is_empty() {
        event["queryStringParameters"] = json!(query.iter().map(|(k,v)|(k,v.last())).collect::<BTreeMap<_,_>>());
        event["multiValueQueryStringParameters"] = json!(query);
    }
    event
}

pub(super) fn event(request: &Request<'_>, version: &str) -> Value {
    let endpoint = url::Url::parse(&request.ctx.endpoint).expect("endpoint");
    let (mut headers, query) = parameters(request.headers, request.uri, request.peer, &endpoint);
    let media = request
        .headers
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    let text = media.starts_with("text/")
        || media.ends_with("+json")
        || media.ends_with("+xml")
        || matches!(
            media.as_str(),
            "application/json"
                | "application/xml"
                | "application/javascript"
                | "application/x-www-form-urlencoded"
        );
    let (body, encoded) = if request.body.is_empty() {
        (Value::Null, false)
    } else if text && let Ok(text) = std::str::from_utf8(&request.body) {
        (json!(text), false)
    } else {
        (json!(STANDARD.encode(&request.body)), true)
    };
    let now = chrono::Utc::now();
    let time = now.format("%d/%b/%Y:%H:%M:%S %z").to_string();
    let mut context = json!({"accountId":request.ctx.account,"apiId":request.api,"domainName":endpoint.host_str().unwrap_or("localhost"),"domainPrefix":request.api,"requestId":request.id,"stage":request.stage["stageName"]});
    if let Some(host) = request.domain {
        context["domainName"] = json!(host);
        context["domainPrefix"] = json!(host.split('.').next());
    }
    if let Some(authorization) = &request.authorization {
        context["authorizer"] = if request.route["authorizationType"] == "CUSTOM" {
            if version == "2.0" {
                json!({"lambda":authorization["context"]})
            } else {
                let mut value = authorization["context"].clone();
                if let Some(principal) = authorization.get("principalId") {
                    value["principalId"] = principal.clone();
                }
                value
            }
        } else if version == "2.0" {
            json!({"jwt":authorization})
        } else {
            authorization.clone()
        };
    }
    let mut event = if version == "2.0" {
        context["routeKey"] = request.route["routeKey"].clone();
        context["time"] = json!(time);
        context["timeEpoch"] = json!(now.timestamp_millis());
        context["http"] = json!({"method":request.method.as_str(),"path":request.raw_path,"protocol":"HTTP/1.1","sourceIp":request.peer.ip().to_string(),"userAgent":request.headers.get("user-agent").and_then(|v|v.to_str().ok()).unwrap_or("")});
        let cookies = headers
            .remove("cookie")
            .unwrap_or_default()
            .iter()
            .flat_map(|v| v.split(';'))
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .map(str::to_owned)
            .collect::<Vec<_>>();
        let mut event = json!({"version":"2.0","routeKey":request.route["routeKey"],"rawPath":request.raw_path,"rawQueryString":request.uri.query().unwrap_or_default(),"headers":headers.iter().map(|(k,v)|(k,v.join(","))).collect::<BTreeMap<_,_>>(),"requestContext":context,"isBase64Encoded":encoded});
        if !cookies.is_empty() {
            event["cookies"] = json!(cookies);
        }
        if !query.is_empty() {
            event["queryStringParameters"] = json!(
                query
                    .iter()
                    .map(|(k, v)| (k, v.join(",")))
                    .collect::<BTreeMap<_, _>>()
            );
        }
        if !body.is_null() {
            event["body"] = body;
        }
        event
    } else {
        let resource = request.route["routeKey"]
            .as_str()
            .and_then(|v| v.split_once(' '))
            .map(|(_, v)| v)
            .unwrap_or("$default");
        context["httpMethod"] = json!(request.method.as_str());
        let path = if request.domain.is_some() {request.uri.path()} else {request.raw_path};
        context["path"] = json!(path);
        context["protocol"] = json!("HTTP/1.1");
        context["requestTime"] = json!(time);
        context["requestTimeEpoch"] = json!(now.timestamp_millis());
        context["resourcePath"] = json!(resource);
        context["extendedRequestId"] = json!(request.id);
        context["identity"] = json!({"sourceIp":request.peer.ip().to_string(),"userAgent":request.headers.get("user-agent").and_then(|v|v.to_str().ok())});
        json!({"version":"1.0","resource":resource,"path":path,"httpMethod":request.method.as_str(),"headers":headers.iter().map(|(k,v)|(k,v.last().expect("header"))).collect::<BTreeMap<_,_>>(),"multiValueHeaders":headers,"queryStringParameters":if query.is_empty() {Value::Null} else {json!(query.iter().map(|(k,v)|(k,v.last().expect("query"))).collect::<BTreeMap<_,_>>())},"multiValueQueryStringParameters":if query.is_empty() {Value::Null} else {json!(query)},"requestContext":context,"body":body,"isBase64Encoded":encoded,"pathParameters":null,"stageVariables":null})
    };
    if !request.parameters.is_empty() {
        event["pathParameters"] = json!(request.parameters);
    }
    if request.stage["stageVariables"]
        .as_object()
        .is_some_and(|v| !v.is_empty())
    {
        event["stageVariables"] = request.stage["stageVariables"].clone();
    }
    event
}
