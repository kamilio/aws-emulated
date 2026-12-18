use super::*;
fn strings(value: &Value) -> bool {
    value
        .as_array()
        .is_some_and(|a| a.iter().all(Value::is_string))
}
pub(super) fn tags(value: &Value) -> Result<(), Error> {
    if value.as_object().is_none_or(|v| {
        v.len() > 50 || v.iter()
            .any(|(k, v)| k.is_empty() || k.len() > 128 || v.as_str().is_none_or(|s| s.len() > 256))
    }) {
        return Err(invalid("Invalid tags"));
    }
    Ok(())
}
pub(super) fn api(value: &Value) -> Result<(), Error> {
    if required(value, "name")?.len() > 1024 {
        return Err(invalid("Invalid API name"));
    }
    if !matches!(
        value["apiKeySource"].as_str(),
        Some("HEADER" | "AUTHORIZER")
    ) {
        return Err(invalid("Invalid API key source"));
    }
    if !value["disableExecuteApiEndpoint"].is_boolean() || !strings(&value["binaryMediaTypes"]) {
        return Err(invalid("Invalid API settings"));
    }
    let types = &value["endpointConfiguration"]["types"];
    if !strings(types)
        || types.as_array().is_none_or(|v| v.len() != 1)
        || !matches!(types[0].as_str(), Some("EDGE" | "REGIONAL"))
    {
        return Err(Error::unsupported("Private REST API endpoints"));
    }
    if value["endpointConfiguration"]
        .get("vpcEndpointIds")
        .is_some()
    {
        return Err(Error::unsupported("VPC endpoint IDs"));
    }
    if let Some(v) = value.get("minimumCompressionSize").filter(|v| !v.is_null())
        && v.as_u64().is_none_or(|v| v > 10 * 1024 * 1024)
    {
        return Err(invalid("Invalid compression size"));
    }
    if let Some(v) = value.get("policy") {
        serde_json::from_str::<Value>(v.as_str().ok_or_else(|| invalid("Invalid policy"))?)
            .map_err(|_| invalid("Invalid policy JSON"))?;
    }
    tags(&value["tags"])
}
pub(super) fn verb(verb: &str) -> Result<(), Error> {
    if !matches!(
        verb,
        "GET" | "POST" | "PUT" | "PATCH" | "DELETE" | "HEAD" | "OPTIONS" | "ANY"
    ) {
        return Err(invalid("Invalid HTTP method"));
    }
    Ok(())
}
pub(super) fn method(value: &Value) -> Result<(), Error> {
    verb(required(value, "httpMethod")?)?;
    if !matches!(
        value["authorizationType"].as_str(),
        Some("NONE" | "CUSTOM" | "COGNITO_USER_POOLS")
    ) {
        return Err(Error::unsupported("REST API method authorization"));
    }
    if matches!(
        value["authorizationType"].as_str(),
        Some("CUSTOM" | "COGNITO_USER_POOLS")
    ) {
        required(value, "authorizerId")?;
    } else if value["authorizerId"]
        .as_str()
        .is_some_and(|v| !v.is_empty())
    {
        return Err(invalid(
            "authorizerId requires CUSTOM or COGNITO_USER_POOLS authorization",
        ));
    }
    if !value["apiKeyRequired"].is_boolean() {
        return Err(invalid("apiKeyRequired must be a boolean"));
    }
    if value
        .get("requestValidatorId")
        .is_some_and(|v| v.as_str().is_none_or(str::is_empty))
    {
        return Err(invalid("Invalid request validator identifier"));
    }
    if let Some(scopes) = value.get("authorizationScopes") {
        let scopes = scopes
            .as_array()
            .ok_or_else(|| invalid("Invalid authorization scopes"))?;
        if !scopes.is_empty() && value["authorizationType"] != "COGNITO_USER_POOLS" {
            return Err(Error::unsupported("Scopes require a Cognito authorizer"));
        }
        if scopes.iter().any(|v| {
            v.as_str()
                .is_none_or(|v| v.is_empty() || v.chars().any(char::is_whitespace))
        }) {
            return Err(invalid("Invalid authorization scope"));
        }
    }
    if let Some(v) = value.get("requestParameters") {
        for (key, v) in v
            .as_object()
            .ok_or_else(|| invalid("Invalid request parameters"))?
        {
            if !v.is_boolean()
                || ![
                    "method.request.path.",
                    "method.request.querystring.",
                    "method.request.header.",
                ]
                .iter()
                .any(|p| key.starts_with(p) && key.len() > p.len())
            {
                return Err(invalid("Invalid method request parameter"));
            }
        }
    }
    Ok(())
}
pub(super) fn lambda_arn(uri: &str) -> Result<&str, Error> {
    let outer = uri.splitn(6, ':').collect::<Vec<_>>();
    if outer.len() != 6
        || outer[0] != "arn"
        || !["aws", "aws-cn", "aws-us-gov"].contains(&outer[1])
        || outer[2] != "apigateway"
        || outer[4] != "lambda"
    {
        return Err(invalid("Expected Lambda invocation URI"));
    }
    let arn = outer[5]
        .strip_prefix("path/2015-03-31/functions/")
        .and_then(|v| v.strip_suffix("/invocations"))
        .ok_or_else(|| invalid("Expected Lambda invocation URI"))?;
    let p = arn.split(':').collect::<Vec<_>>();
    if !(7..=8).contains(&p.len())
        || p[0] != "arn"
        || p[2] != "lambda"
        || p[5] != "function"
        || p[6].is_empty()
    {
        return Err(invalid("Invalid Lambda function ARN"));
    }
    Ok(arn)
}
pub(super) fn integration(
    db: &Connection,
    ctx: &Context,
    value: &Value,
    method: &Value,
) -> Result<(), Error> {
    if !matches!(
        value["type"].as_str(),
        Some("HTTP" | "HTTP_PROXY" | "AWS" | "AWS_PROXY" | "MOCK")
    ) {
        return Err(Error::unsupported(
            "REST integration type; MOCK, HTTP, HTTP_PROXY, SQS/DynamoDB/Step Functions/Lambda AWS and Lambda AWS_PROXY are supported",
        ));
    }
    if value["type"] == "MOCK" {
        if let Some(verb_name) = value["httpMethod"].as_str() {
            verb(verb_name)?;
        }
        if value["uri"].as_str().is_some_and(|v| !v.is_empty()) {
            return Err(invalid("MOCK integrations do not have a URI"));
        }
    } else {
        verb(required(value, "httpMethod")?)?;
        let uri = required(value, "uri")?;
        if matches!(value["type"].as_str(), Some("HTTP" | "HTTP_PROXY")) {
            let parsed = url::Url::parse(uri).map_err(|_| invalid("Invalid integration URI"))?;
            if !matches!(parsed.scheme(), "http" | "https")
                || parsed.host_str().is_none()
                || !parsed.username().is_empty()
                || parsed.password().is_some()
                || parsed.fragment().is_some()
            {
                return Err(invalid("Invalid integration URI"));
            }
        } else if value["type"] == "AWS" {
            if uri.split(':').nth(4) == Some("lambda") {
                lambda_arn(uri)?;
            } else {
                aws_uri(uri)?;
            }
            if value["httpMethod"] != "POST" {
                return Err(invalid("AWS service integrations require POST"));
            }
        } else {
            lambda_arn(uri)?;
            if value["httpMethod"] != "POST" {
                return Err(invalid("Lambda integrations require POST"));
            }
        }
    }
    match value["connectionType"].as_str() {
        Some("INTERNET") if value.get("connectionId").is_none() && value.get("integrationTarget").is_none() => {}
        Some("VPC_LINK") if matches!(value["type"].as_str(), Some("HTTP" | "HTTP_PROXY")) => {
            private::target(db, ctx, value, None)?;
        }
        _ => return Err(invalid("Invalid connection type or private integration fields")),
    }
    if value["timeoutInMillis"]
        .as_u64()
        .is_none_or(|n| !(50..=29000).contains(&n))
    {
        return Err(invalid("Timeout must be 50–29000 milliseconds"));
    }
    if !matches!(
        value["passthroughBehavior"].as_str(),
        Some("WHEN_NO_MATCH" | "WHEN_NO_TEMPLATES" | "NEVER")
    ) {
        return Err(invalid("Invalid passthrough behavior"));
    }
    if value.get("tlsConfig").is_some() {
        return Err(Error::unsupported("tlsConfig"));
    }
    if let Some(credentials) = value.get("credentials") {
        if value["type"] != "AWS" {
            return Err(Error::unsupported("Integration credentials"));
        }
        role_account(
            credentials
                .as_str()
                .ok_or_else(|| invalid("Invalid integration credentials"))?,
        )?;
    }
    if value
        .get("responseTransferMode")
        .is_some_and(|v| v != "BUFFERED")
    {
        return Err(Error::unsupported("Streaming REST responses"));
    }
    if matches!(value["type"].as_str(), Some("MOCK" | "HTTP" | "AWS")) {
        content_handling(value)?;
    } else if value.get("contentHandling").is_some() {
        return Err(Error::unsupported("Proxy integration content handling"));
    }
    templates(value, "requestTemplates")?;
    if !matches!(value["type"].as_str(), Some("MOCK" | "HTTP" | "AWS"))
        && value["requestTemplates"]
            .as_object()
            .is_some_and(|v| !v.is_empty())
    {
        return Err(Error::unsupported("Proxy integration request templates"));
    }
    for response in value["integrationResponses"]
        .as_object()
        .into_iter()
        .flat_map(|v| v.values())
    {
        integration_response(response)?;
    }
    if value
        .get("cacheKeyParameters")
        .is_some_and(|v| v.as_array().is_none_or(|v| !v.is_empty()))
    {
        return Err(Error::unsupported("REST integration caching"));
    }
    if let Some(parameters) = value.get("requestParameters") {
        for (key, source) in parameters
            .as_object()
            .ok_or_else(|| invalid("Invalid integration request parameters"))?
        {
            if ![
                "integration.request.path.",
                "integration.request.querystring.",
                "integration.request.header.",
            ]
            .iter()
            .any(|prefix| key.starts_with(prefix) && key.len() > prefix.len())
            {
                return Err(invalid("Invalid integration request parameter"));
            }
            let source = source
                .as_str()
                .ok_or_else(|| invalid("Invalid parameter mapping"))?;
            if source.starts_with("method.request.") {
                if method["requestParameters"].get(source).is_none() {
                    return Err(invalid("Mapped method request parameter is not declared"));
                }
            } else if !source.starts_with("stageVariables.")
                && !source
                    .strip_prefix("context.authorizer.")
                    .is_some_and(|v| !v.is_empty())
                && !(source.starts_with('\'') && source.ends_with('\'') && source.len() >= 2)
            {
                return Err(Error::unsupported(
                    "Integration parameter mapping expression",
                ));
            }
        }
    }
    Ok(())
}
pub(super) fn stage(value: &Value) -> Result<(), Error> {
    let name = required(value, "stageName")?;
    if name.len() > 128
        || !name
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-')
    {
        return Err(invalid("Invalid stage name"));
    }
    for key in ["cacheClusterEnabled", "tracingEnabled"] {
        if value[key] != false {
            return Err(Error::unsupported(key));
        }
    }
    for key in [
        "canarySettings",
        "accessLogSettings",
        "clientCertificateId",
        "webAclArn",
    ] {
        if value.get(key).is_some() {
            return Err(Error::unsupported(key));
        }
    }
    if value["variables"].as_object().is_none_or(|v| {
        v.iter().any(|(k, v)| {
            k.is_empty()
                || !k.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
                || !v.is_string()
        })
    }) {
        return Err(invalid("Invalid stage variables"));
    }
    tags(&value["tags"])
}
// API Gateway patches carry scalar values as strings, including booleans/numbers.
pub(super) fn patch(value: &mut Value, input: &Value, allowed: &[&str]) -> Result<(), Error> {
    for op in input["patchOperations"]
        .as_array()
        .ok_or_else(|| invalid("patchOperations is required"))?
    {
        let path = required(op, "path")?;
        let parts = path
            .strip_prefix('/')
            .ok_or_else(|| invalid("Invalid patch path"))?
            .split('/')
            .map(|v| v.replace("~1", "/").replace("~0", "~"))
            .collect::<Vec<_>>();
        if parts.len() > 2 || !allowed.contains(&parts[0].as_str()) {
            return Err(Error::unsupported(&format!("Patch path {path}")));
        }
        if parts.len() == 1 && ["providerARNs", "authorizationScopes"].contains(&parts[0].as_str())
        {
            let item = required(op, "value")?;
            if value.get(&parts[0]).is_none() {
                value[&parts[0]] = json!([]);
            }
            let values = value[&parts[0]]
                .as_array_mut()
                .ok_or_else(|| invalid("Invalid list patch"))?;
            match required(op, "op")? {
                "add" => {
                    if !values.iter().any(|v| v == item) {
                        values.push(json!(item));
                    }
                }
                "remove" => values.retain(|v| v != item),
                _ => return Err(Error::unsupported("List patch operation")),
            }
            continue;
        }
        if parts[0] == "binaryMediaTypes" && parts.len() == 2 {
            let values = value["binaryMediaTypes"]
                .as_array_mut()
                .ok_or_else(|| invalid("Invalid binary media types"))?;
            match required(op, "op")? {
                "add" => {
                    if !values.iter().any(|v| v == &parts[1]) {
                        values.push(json!(parts[1]));
                    }
                }
                "remove" => values.retain(|v| v != &parts[1]),
                "replace" => {
                    let replacement = required(op, "value")?;
                    let old = values
                        .iter_mut()
                        .find(|v| *v == &parts[1])
                        .ok_or_else(|| invalid("Binary media type does not exist"))?;
                    *old = json!(replacement);
                }
                _ => return Err(Error::unsupported("Binary media patch operation")),
            }
            continue;
        }
        if parts == ["minimumCompressionSize"]
            && (op["value"].is_null() || op["value"] == "")
            && matches!(op["op"].as_str(), Some("replace" | "remove"))
        {
            value
                .as_object_mut()
                .expect("API")
                .remove("minimumCompressionSize");
            continue;
        }
        // Terraform uses an empty string when removing integration contentHandling.
        if parts == ["contentHandling"] && op["op"] == "replace" && op["value"] == "" {
            value
                .as_object_mut()
                .expect("integration")
                .remove("contentHandling");
            continue;
        }
        // Terraform clears these optional method fields with replace and no value.
        if parts.len() == 1
            && [
                "requestValidatorId",
                "operationName",
                "contentHandling",
                "credentials",
            ]
            .contains(&parts[0].as_str())
            && op["op"] == "replace"
            && op["value"].is_null()
        {
            value.as_object_mut().expect("method").remove(&parts[0]);
            continue;
        }
        let key = parts.last().expect("path");
        let parent = if parts.len() == 2 {
            if value.get(&parts[0]).is_none() {
                value[&parts[0]] = json!({});
            }
            &mut value[&parts[0]]
        } else {
            &mut *value
        };
        let object = parent
            .as_object_mut()
            .ok_or_else(|| invalid("Invalid patch path"))?;
        match required(op, "op")? {
            "remove" => {
                object.remove(key);
            }
            "add" | "replace" => {
                let text = op["value"]
                    .as_str()
                    .ok_or_else(|| invalid("Patch value is required"))?;
                let typed = if matches!(
                    key.as_str(),
                    "disableExecuteApiEndpoint"
                        | "apiKeyRequired"
                        | "cacheClusterEnabled"
                        | "tracingEnabled"
                        | "validateRequestBody"
                        | "validateRequestParameters"
                ) || ["requestParameters", "responseParameters"]
                    .contains(&parts[0].as_str())
                    && text.parse::<bool>().is_ok()
                {
                    json!(
                        text.parse::<bool>()
                            .map_err(|_| invalid("Invalid boolean patch value"))?
                    )
                } else if matches!(
                    key.as_str(),
                    "timeoutInMillis" | "minimumCompressionSize" | "authorizerResultTtlInSeconds"
                ) {
                    json!(
                        text.parse::<u64>()
                            .map_err(|_| invalid("Invalid numeric patch value"))?
                    )
                } else {
                    json!(text)
                };
                object.insert(key.clone(), typed);
            }
            _ => return Err(Error::unsupported("JSON patch operation")),
        }
    }
    Ok(())
}

pub(super) fn templates(value: &Value, field: &str) -> Result<(), Error> {
    if let Some(templates) = value.get(field) {
        for (media, source) in templates
            .as_object()
            .ok_or_else(|| invalid("Invalid mapping templates"))?
        {
            if media.is_empty() || source.as_str().is_none_or(|v| v.len() > 300 * 1024) {
                return Err(invalid("Invalid mapping template; maximum size is 300 KiB"));
            }
        }
    }
    Ok(())
}
pub(super) fn integration_response(value: &Value) -> Result<(), Error> {
    let code = required(value, "statusCode")?;
    if code.len() != 3
        || code
            .parse::<u16>()
            .ok()
            .is_none_or(|v| !(100..=599).contains(&v))
    {
        return Err(invalid("Invalid response status code"));
    }
    if let Some(pattern) = value.get("selectionPattern") {
        let pattern = pattern
            .as_str()
            .ok_or_else(|| invalid("Invalid selection pattern"))?;
        if pattern.len() > 1024 || regex::Regex::new(&format!("^(?:{pattern})$")).is_err() {
            return Err(invalid("Unsupported or invalid selection pattern"));
        }
    }
    content_handling(value)?;
    templates(value, "responseTemplates")?;
    if let Some(parameters) = value.get("responseParameters") {
        for (target, source) in parameters
            .as_object()
            .ok_or_else(|| invalid("Invalid response parameters"))?
        {
            let name = target
                .strip_prefix("method.response.header.")
                .ok_or_else(|| invalid("Invalid response header mapping"))?;
            axum::http::HeaderName::from_bytes(name.as_bytes())
                .map_err(|_| invalid("Invalid response header name"))?;
            let source = source
                .as_str()
                .ok_or_else(|| invalid("Invalid response mapping"))?;
            if !(source.len() >= 2 && source.starts_with('\'') && source.ends_with('\''))
                && ![
                    "integration.response.header.",
                    "integration.response.body.",
                    "context.authorizer.",
                    "stageVariables.",
                ]
                .iter()
                .any(|prefix| source.starts_with(prefix) && source.len() > prefix.len())
            {
                return Err(Error::unsupported("Response parameter expression"));
            }
        }
    }
    Ok(())
}

fn content_handling(value: &Value) -> Result<(), Error> {
    if value
        .get("contentHandling")
        .is_some_and(|v| !matches!(v.as_str(), Some("CONVERT_TO_BINARY" | "CONVERT_TO_TEXT")))
    {
        return Err(invalid("Invalid content handling strategy"));
    }
    Ok(())
}

// The service field of API Gateway's integration ARN names the local service.
// It is never treated as a URL or an outbound AWS endpoint.
pub(super) fn aws_uri(uri: &str) -> Result<(&str, &str, &str, &str), Error> {
    let p: Vec<_> = uri.splitn(6, ':').collect();
    if p.len() != 6
        || p[0] != "arn"
        || !["aws", "aws-cn", "aws-us-gov"].contains(&p[1])
        || p[2] != "apigateway"
        || !["sqs", "dynamodb", "states", "sync-states"].contains(&p[4])
    {
        return Err(Error::unsupported(
            "AWS integration URI; SQS, DynamoDB and Step Functions are supported",
        ));
    }
    let (mode, target) = p[5]
        .split_once('/')
        .ok_or_else(|| invalid("Invalid AWS service integration URI"))?;
    if !["path", "action"].contains(&mode)
        || (mode == "action" && target.split('&').next().is_none_or(str::is_empty))
        || target.contains('#')
    {
        return Err(invalid("Invalid AWS service integration URI"));
    }
    if p[4] != "sqs" && mode == "path" && !target.trim_matches('/').is_empty() {
        return Err(Error::unsupported(
            "JSON service integrations require an action or root path URI",
        ));
    }
    Ok((p[3], p[4], mode, target))
}
pub(super) fn role_account(arn: &str) -> Result<&str, Error> {
    let p: Vec<_> = arn.splitn(6, ':').collect();
    if p.len() != 6
        || p[0] != "arn"
        || !["aws", "aws-cn", "aws-us-gov"].contains(&p[1])
        || p[2] != "iam"
        || !p[3].is_empty()
        || p[4].len() != 12
        || !p[4].bytes().all(|b| b.is_ascii_digit())
        || !p[5].strip_prefix("role/").is_some_and(|v| !v.is_empty())
    {
        return Err(invalid("Integration credentials must be an IAM role ARN"));
    }
    Ok(p[4])
}
