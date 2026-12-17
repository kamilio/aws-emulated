use super::*;
pub(super) fn tags(value: &Value) -> Result<(), Error> {
    let tags = value
        .as_object()
        .ok_or_else(|| invalid("tags must be an object"))?;
    if tags.len() > 50
        || tags.iter().any(|(k, v)| {
            k.is_empty()
                || k.len() > 128
                || k.starts_with("aws:")
                || v.as_str().is_none_or(|v| v.len() > 256)
        })
    {
        return Err(invalid("Invalid tags"));
    }
    Ok(())
}
pub(super) fn validate(kind: &str, value: &Value) -> Result<(), Error> {
    let fields: &[&str] = match kind {
        "apis" => &[
            "apiId",
            "apiEndpoint",
            "apiKeySelectionExpression",
            "createdDate",
            "apiGatewayManaged",
            "name",
            "protocolType",
            "description",
            "corsConfiguration",
            "disableExecuteApiEndpoint",
            "disableSchemaValidation",
            "ipAddressType",
            "routeKey",
            "routeSelectionExpression",
            "target",
            "tags",
            "version",
        ],
        "integrations" => &[
            "integrationId",
            "apiGatewayManaged",
            "integrationType",
            "integrationUri",
            "integrationMethod",
            "payloadFormatVersion",
            "timeoutInMillis",
            "connectionType",
            "connectionId",
            "tlsConfig",
            "requestParameters",
            "description",
        ],
        "routes" => &[
            "routeId",
            "routeKey",
            "target",
            "authorizationType",
            "authorizerId",
            "authorizationScopes",
            "apiKeyRequired",
            "operationName",
            "apiGatewayManaged",
        ],
        "authorizers" => &[
            "authorizerId",
            "authorizerType",
            "name",
            "identitySource",
            "jwtConfiguration",
            "authorizerUri",
            "authorizerPayloadFormatVersion",
            "authorizerResultTtlInSeconds",
            "enableSimpleResponses",
        ],
        "stages" => &[
            "stageName",
            "autoDeploy",
            "deploymentId",
            "description",
            "stageVariables",
            "tags",
            "defaultRouteSettings",
            "routeSettings",
            "createdDate",
            "lastUpdatedDate",
            "apiGatewayManaged",
        ],
        "deployments" => &[
            "deploymentId",
            "description",
            "stageName",
            "autoDeployed",
            "createdDate",
            "deploymentStatus",
        ],
        _ => return Err(Error::unsupported(kind)),
    };
    for (key, v) in value
        .as_object()
        .ok_or_else(|| invalid("Expected object"))?
    {
        if !fields.contains(&key.as_str()) {
            return Err(Error::unsupported(&format!("{kind}.{key}")));
        }
        match key.as_str() {
            "tags" => tags(v)?,
            "identitySource" => authorizers::identity_sources(v)?,
            "jwtConfiguration" => authorizers::jwt_configuration(v)?,
            "authorizationScopes" => {
                if v.as_array().is_none_or(|v| {
                    v.len() > 10
                        || v.iter().any(|v| {
                            v.as_str().is_none_or(|v| {
                                v.is_empty() || v.len() > 100 || v.chars().any(char::is_whitespace)
                            })
                        })
                }) {
                    return Err(invalid("Invalid authorizationScopes"));
                }
            }
            "enableSimpleResponses"
            | "disableExecuteApiEndpoint"
            | "disableSchemaValidation"
            | "autoDeploy"
            | "apiKeyRequired"
            | "apiGatewayManaged"
            | "autoDeployed" => {
                if !v.is_boolean() {
                    return Err(invalid(format!("{key} must be a boolean")));
                }
            }
            "authorizerResultTtlInSeconds" => {
                if v.as_u64().is_none_or(|v| v > 3600) {
                    return Err(invalid("Authorizer TTL must be between 0 and 3600"));
                }
            }
            "authorizerPayloadFormatVersion" => {
                if v != "1.0" && v != "2.0" {
                    return Err(invalid("Invalid authorizer payload format"));
                }
            }
            "authorizerUri" => {
                lambda_arn(
                    v.as_str()
                        .ok_or_else(|| invalid("Invalid authorizer URI"))?,
                )?;
            }
            "timeoutInMillis" => {
                if v.as_u64().is_none_or(|n| !(50..=30000).contains(&n)) {
                    return Err(invalid("timeoutInMillis must be between 50 and 30000"));
                }
            }
            "stageVariables" => {
                let vars = v
                    .as_object()
                    .ok_or_else(|| invalid("stageVariables must be an object"))?;
                if vars.len() > 100
                    || vars.iter().any(|(k, v)| {
                        k.is_empty()
                            || k.len() > 64
                            || !k.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
                            || v.as_str().is_none_or(|v| v.len() > 512)
                    })
                {
                    return Err(invalid("Invalid stage variables"));
                }
            }
            "tlsConfig" => {
                let config = v
                    .as_object()
                    .ok_or_else(|| invalid("tlsConfig must be an object"))?;
                if config.keys().any(|key| key != "serverNameToVerify") {
                    return Err(invalid("Unknown TLS configuration field"));
                }
                if let Some(name) = config.get("serverNameToVerify") {
                    let name = name
                        .as_str()
                        .ok_or_else(|| invalid("Invalid TLS server name"))?;
                    if !name.is_empty()
                        && (name.len() > 253
                            || !matches!(url::Host::parse(name), Ok(url::Host::Domain(_)))
                            || name.split('.').any(|label| {
                                label.is_empty()
                                    || label.len() > 63
                                    || label.starts_with('-')
                                    || label.ends_with('-')
                                    || !label
                                        .bytes()
                                        .all(|c| c.is_ascii_alphanumeric() || c == b'-')
                            }))
                    {
                        return Err(invalid("TLS server name must be a DNS hostname"));
                    }
                }
            }
            "requestParameters" => {
                let mappings = v
                    .as_object()
                    .ok_or_else(|| invalid("requestParameters must be an object"))?;
                if mappings
                    .iter()
                    .any(|(key, value)| key != "overwrite:path" || value != "$request.path")
                {
                    return Err(Error::unsupported(
                        "Only overwrite:path=$request.path is supported",
                    ));
                }
            }
            "corsConfiguration" => cors(v)?,
            "defaultRouteSettings" => route_settings(v)?,
            "routeSettings" => {
                for (key, settings) in v.as_object().ok_or_else(|| invalid("Invalid routeSettings"))? {
                    route(key)?;
                    route_settings(settings)?;
                }
            }
            _ => {
                if !v.is_string() {
                    return Err(invalid(format!("{key} must be a string")));
                }
            }
        }
    }
    if value
        .get("name")
        .is_some_and(|v| v.as_str().is_none_or(|s| s.is_empty() || s.len() > 128))
    {
        return Err(invalid("Invalid API name"));
    }
    if value.get("protocolType").is_some_and(|v| v != "HTTP" && v != "WEBSOCKET") {
        return Err(invalid("Invalid protocolType"));
    }
    if value.get("ipAddressType").is_some_and(|v| v != "ipv4") {
        return Err(Error::unsupported("Dual-stack APIs"));
    }
    if value["protocolType"] != "WEBSOCKET" && value
        .get("routeSelectionExpression")
        .is_some_and(|v| v != "$request.method $request.path")
    {
        return Err(invalid("HTTP APIs require $request.method $request.path"));
    }
    if value
        .get("apiKeySelectionExpression")
        .is_some_and(|v| v != "$request.header.x-api-key")
    {
        return Err(Error::unsupported("apiKeySelectionExpression"));
    }
    if value["disableSchemaValidation"] == true {
        return Err(Error::unsupported("disableSchemaValidation"));
    }
    if value["apiKeyRequired"] == true
        || value
            .get("authorizationType")
            .is_some_and(|v| v != "NONE" && v != "JWT" && v != "CUSTOM")
    {
        return Err(Error::unsupported("Route authorization"));
    }
    if value
        .get("authorizerType")
        .is_some_and(|v| v != "JWT" && v != "REQUEST")
    {
        return Err(Error::unsupported("Authorizer type"));
    }
    if let Some(key) = value["routeKey"].as_str() {
        route(key)?;
    }
    if let Some(stage) = value["stageName"].as_str()
        && stage != "$default"
        && (stage.is_empty()
            || stage.len() > 128
            || !stage
                .bytes()
                .all(|v| v.is_ascii_alphanumeric() || b"_-".contains(&v)))
    {
        return Err(invalid("Invalid stage name"));
    }
    if kind == "integrations" {
        if value
            .get("integrationType")
            .is_some_and(|v| v != "AWS_PROXY" && v != "HTTP_PROXY")
        {
            return Err(Error::unsupported("Integration type"));
        }
        if value
            .get("connectionType")
            .is_some_and(|v| v != "INTERNET" && v != "VPC_LINK")
        {
            return Err(invalid("Invalid connectionType"));
        }
        if value["tlsConfig"]["serverNameToVerify"]
            .as_str()
            .is_some_and(|v| !v.is_empty())
            && value.get("connectionType").is_some_and(|v| v != "VPC_LINK")
        {
            return Err(invalid("TLS configuration requires a private integration"));
        }
        if value["connectionType"] == "VPC_LINK" {
            if value
                .get("integrationType")
                .is_some_and(|v| v != "HTTP_PROXY")
            {
                return Err(invalid("VPC links require HTTP_PROXY integrations"));
            }
        } else if value.get("connectionType").is_some()
            && value["connectionId"]
                .as_str()
                .is_some_and(|v| !v.is_empty())
        {
            return Err(invalid("connectionId requires VPC_LINK"));
        }
        if value.get("connectionType").is_some()
            && value["connectionType"] != "VPC_LINK"
            && value["requestParameters"]
                .as_object()
                .is_some_and(|v| !v.is_empty())
        {
            return Err(Error::unsupported(
                "Path overrides currently require a private integration",
            ));
        }
        if value
            .get("payloadFormatVersion")
            .is_some_and(|v| v != "1.0" && v != "2.0")
        {
            return Err(invalid("Invalid payloadFormatVersion"));
        }
        if let Some(method) = value["integrationMethod"].as_str()
            && ![
                "ANY", "GET", "POST", "PUT", "DELETE", "PATCH", "HEAD", "OPTIONS",
            ]
            .contains(&method)
        {
            return Err(invalid("Invalid integrationMethod"));
        }
        if value["integrationType"] == "HTTP_PROXY"
            && value
                .get("payloadFormatVersion")
                .is_some_and(|v| v != "1.0")
        {
            return Err(invalid(
                "HTTP proxy integrations require payloadFormatVersion 1.0",
            ));
        }
        if let Some(uri) = value["integrationUri"].as_str() {
            if value["integrationType"] == "AWS_PROXY" {
                lambda_arn(uri)?;
                if value.get("integrationMethod").is_some_and(|v| v != "POST") {
                    return Err(invalid("Lambda integrations require POST"));
                }
            } else if value["integrationType"] == "HTTP_PROXY"
                && value.get("connectionType").is_some_and(|v| v != "VPC_LINK")
            {
                let url = url::Url::parse(uri).map_err(|_| invalid("Invalid integration URI"))?;
                if !matches!(url.scheme(), "http" | "https")
                    || url.host_str().is_none()
                    || !url.username().is_empty()
                    || url.password().is_some()
                    || url.fragment().is_some()
                {
                    return Err(invalid("Invalid HTTP integration URI"));
                }
            }
        }
    }
    Ok(())
}
pub(super) fn websocket(kind: &str, value: &Value) -> Result<(), Error> {
    let fields: &[&str] = match kind {
        "routes" => &[
            "routeId", "routeKey", "target", "authorizationType", "authorizerId",
            "authorizationScopes", "apiKeyRequired", "operationName", "apiGatewayManaged",
            "modelSelectionExpression", "requestModels", "requestParameters",
            "routeResponseSelectionExpression",
        ],
        "integrations" => &[
            "integrationId", "apiGatewayManaged", "integrationType", "integrationUri",
            "integrationMethod", "payloadFormatVersion", "timeoutInMillis", "connectionType",
            "connectionId", "credentialsArn", "description", "contentHandlingStrategy",
            "passthroughBehavior", "requestParameters", "requestTemplates",
            "templateSelectionExpression", "integrationResponseSelectionExpression",
        ],
        _ => return Err(Error::unsupported(kind)),
    };
    for (key, v) in value.as_object().ok_or_else(|| invalid("Expected object"))? {
        if !fields.contains(&key.as_str()) {
            return Err(Error::unsupported(&format!("{kind}.{key}")));
        }
        match key.as_str() {
            "apiKeyRequired" | "apiGatewayManaged" => {
                if !v.is_boolean() {
                    return Err(invalid(format!("{key} must be a boolean")));
                }
            }
            "timeoutInMillis" => {
                if v.as_u64().is_none_or(|n| !(50..=29000).contains(&n)) {
                    return Err(invalid("timeoutInMillis must be between 50 and 29000"));
                }
            }
            "authorizationScopes" => {
                if v.as_array().is_none_or(|items| items.iter().any(|v| !v.is_string())) {
                    return Err(invalid("authorizationScopes must be an array of strings"));
                }
            }
            "requestParameters" if kind == "routes" => {
                let parameters = v.as_object()
                    .ok_or_else(|| invalid("requestParameters must be an object"))?;
                for (name, parameter) in parameters {
                    let parameter = parameter.as_object()
                        .ok_or_else(|| invalid("Route request parameters must be objects"))?;
                    if name.is_empty()
                        || parameter.keys().any(|key| key != "required")
                        || parameter.get("required").is_some_and(|v| !v.is_boolean())
                    {
                        return Err(invalid("Invalid route request parameter"));
                    }
                }
            }
            "requestParameters" | "requestTemplates" | "requestModels" => {
                let mappings = v.as_object()
                    .ok_or_else(|| invalid(format!("{key} must be an object")))?;
                if mappings.iter().any(|(key, value)| key.is_empty() || !value.is_string()) {
                    return Err(invalid(format!("{key} must map names to strings")));
                }
            }
            _ => {
                if !v.is_string() {
                    return Err(invalid(format!("{key} must be a string")));
                }
            }
        }
    }
    if kind == "routes" {
        if let Some(key) = value["routeKey"].as_str()
            && (key.is_empty() || key.len() > 128 || key.chars().any(char::is_control)
                || (key.starts_with('$') && !["$connect", "$disconnect", "$default"].contains(&key)))
        {
            return Err(invalid("Invalid WebSocket routeKey"));
        }
        if value.get("authorizationType")
            .is_some_and(|v| v != "NONE" && v != "AWS_IAM" && v != "CUSTOM")
        {
            return Err(invalid("Invalid WebSocket authorizationType"));
        }
        if value.get("routeKey").is_some_and(|v| v != "$connect")
            && value.get("authorizationType").is_some_and(|v| v != "NONE")
        {
            return Err(invalid("WebSocket authorization requires the $connect route"));
        }
        if let Some(target) = value["target"].as_str()
            && !target.is_empty()
            && target.strip_prefix("integrations/").is_none_or(|id| id.is_empty() || id.contains('/'))
        {
            return Err(invalid("Invalid route target"));
        }
    } else {
        if value.get("integrationType")
            .is_some_and(|v| !["MOCK", "HTTP", "HTTP_PROXY", "AWS", "AWS_PROXY"].contains(&v.as_str().unwrap_or_default()))
        {
            return Err(invalid("Invalid integrationType"));
        }
        if value.get("connectionType").is_some_and(|v| v != "INTERNET" && v != "VPC_LINK") {
            return Err(invalid("Invalid connectionType"));
        }
        if value.get("contentHandlingStrategy")
            .is_some_and(|v| v != "CONVERT_TO_BINARY" && v != "CONVERT_TO_TEXT")
        {
            return Err(invalid("Invalid contentHandlingStrategy"));
        }
        if value.get("passthroughBehavior")
            .is_some_and(|v| v != "WHEN_NO_MATCH" && v != "WHEN_NO_TEMPLATES" && v != "NEVER")
        {
            return Err(invalid("Invalid passthroughBehavior"));
        }
        if value.get("payloadFormatVersion").is_some_and(|v| v != "1.0") {
            return Err(invalid("WebSocket integrations require payloadFormatVersion 1.0"));
        }
        if let Some(method) = value["integrationMethod"].as_str()
            && !["ANY", "GET", "POST", "PUT", "DELETE", "PATCH", "HEAD", "OPTIONS"].contains(&method)
        {
            return Err(invalid("Invalid integrationMethod"));
        }
        if let Some(uri) = value["integrationUri"].as_str() {
            if value["integrationType"] == "HTTP" || value["integrationType"] == "HTTP_PROXY" {
                let url = url::Url::parse(uri).map_err(|_| invalid("Invalid integration URI"))?;
                if !matches!(url.scheme(), "http" | "https") || url.host_str().is_none()
                    || !url.username().is_empty() || url.password().is_some() || url.fragment().is_some()
                {
                    return Err(invalid("Invalid HTTP integration URI"));
                }
            } else if value["integrationType"] == "AWS_PROXY" {
                lambda_arn(uri)?;
                if value.get("integrationMethod").is_some_and(|v| v != "POST") {
                    return Err(invalid("Lambda integrations require POST"));
                }
            } else if value["integrationType"] == "AWS" && !uri.starts_with("arn:") {
                return Err(invalid("AWS integrations require an ARN"));
            }
        }
    }
    Ok(())
}
pub(super) fn lambda_arn(uri: &str) -> Result<&str, Error> {
    let arn = if uri.contains(":apigateway:") {
        uri.split_once("/functions/")
            .and_then(|(_, s)| s.strip_suffix("/invocations"))
            .ok_or_else(|| invalid("Invalid Lambda integration URI"))?
    } else {
        uri
    };
    let parts = arn.split(':').collect::<Vec<_>>();
    if parts.len() < 7
        || parts.len() > 8
        || parts[0] != "arn"
        || parts[2] != "lambda"
        || parts[5] != "function"
        || parts[6].is_empty()
    {
        return Err(invalid("Expected a Lambda function ARN"));
    }
    Ok(arn)
}
fn route_settings(value: &Value) -> Result<(), Error> {
    for (key, value) in value.as_object().ok_or_else(|| invalid("Invalid route settings"))? {
        match key.as_str() {
            "throttlingBurstLimit" if value.as_u64().is_some_and(|v| v <= i32::MAX as u64) => {},
            "throttlingRateLimit" if value.as_f64().is_some_and(|v| v >= 0.0) => {},
            "throttlingBurstLimit" | "throttlingRateLimit" => return Err(invalid("Invalid route throttle")),
            "detailedMetricsEnabled" if value == false => {},
            _ => return Err(Error::unsupported(key)),
        }
    }
    Ok(())
}
fn route(key: &str) -> Result<(), Error> {
    if key == "$default" {
        return Ok(());
    }
    let (method, path) = key
        .split_once(' ')
        .ok_or_else(|| invalid("Invalid routeKey"))?;
    if ![
        "ANY", "GET", "POST", "PUT", "DELETE", "PATCH", "HEAD", "OPTIONS",
    ]
    .contains(&method)
        || !path.starts_with('/')
        || path.contains([' ', '?', '#'])
    {
        return Err(invalid("Invalid routeKey"));
    }
    let mut names = std::collections::BTreeSet::new();
    let segments = path.split('/').collect::<Vec<_>>();
    for (i, segment) in segments.iter().enumerate() {
        if segment.contains(['{', '}']) {
            let name = segment
                .strip_prefix('{')
                .and_then(|v| v.strip_suffix('}'))
                .ok_or_else(|| invalid("Invalid route parameter"))?;
            if name.ends_with('+') && i != segments.len() - 1 {
                return Err(invalid("Greedy route parameter must be last"));
            }
            let name = name.strip_suffix('+').unwrap_or(name);
            if name.is_empty()
                || !name.bytes().all(|v| v.is_ascii_alphanumeric() || v == b'_')
                || !names.insert(name)
            {
                return Err(invalid("Invalid route parameter"));
            }
        }
    }
    Ok(())
}
fn cors(value: &Value) -> Result<(), Error> {
    for (key, v) in value
        .as_object()
        .ok_or_else(|| invalid("corsConfiguration must be an object"))?
    {
        match key.as_str() {
            "allowCredentials" => {
                if !v.is_boolean() {
                    return Err(invalid("allowCredentials must be a boolean"));
                }
            }
            "maxAge" => {
                if v.as_u64().is_none_or(|v| v > 86400) {
                    return Err(invalid("Invalid CORS maxAge"));
                }
            }
            "allowOrigins" | "allowMethods" | "allowHeaders" | "exposeHeaders" => {
                if v.as_array().is_none_or(|v| {
                    v.len() > 100
                        || v.iter().any(|v| {
                            v.as_str()
                                .is_none_or(|v| v.is_empty() || v.contains(['\r', '\n']))
                        })
                }) {
                    return Err(invalid("Invalid CORS list"));
                }
            }
            _ => return Err(invalid("Invalid CORS field")),
        }
    }
    Ok(())
}
