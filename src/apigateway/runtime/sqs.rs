use super::*;

#[allow(clippy::too_many_arguments)]
pub(super) async fn invoke(
    store: &Store,
    messages: &tokio::sync::Notify,
    request: &Request<'_>,
    api: &Value,
    method: &Value,
    integration: &Value,
    target: &str,
) -> Result<Response, Error> {
    let (region, mode, target) = validation::sqs_uri(target)?;
    let (action, path, fixed) = if mode == "action" {
        let (action, fixed) = target.split_once('&').unwrap_or((target, ""));
        (Some(action), "", fixed)
    } else {
        (None, target, "")
    };
    let target = format!(
        "{}/{}{}{}",
        request.ctx.endpoint,
        path,
        if fixed.is_empty() { "" } else { "?" },
        fixed
    );
    let (verb, target, mut headers, body) = integration_request(request, api, integration, target)?;
    let uri: Uri = target.as_str().parse().map_err(|_| gateway())?;
    let json_protocol = headers.contains_key("x-amz-target")
        || headers
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.starts_with("application/x-amz-json-"));
    let body = if json_protocol {
        if let Some(action) = action {
            headers.insert(
                "x-amz-target",
                format!("AmazonSQS.{action}")
                    .parse()
                    .map_err(|_| gateway())?,
            );
        }
        body.to_vec()
    } else {
        let mut fields: BTreeMap<String, String> = target.query_pairs().into_owned().collect();
        fields.extend(url::form_urlencoded::parse(&body).into_owned());
        if let Some(action) = action {
            fields.insert("Action".into(), action.into());
        }
        url::form_urlencoded::Serializer::new(String::new())
            .extend_pairs(fields)
            .finish()
            .into_bytes()
    };
    let mut context = request.ctx.clone();
    if !region.is_empty() {
        context.region = region.into();
    }
    if let Some(role) = integration["credentials"].as_str() {
        context.account = validation::role_account(role)?.into();
    }
    let (action, query, result) =
        match crate::protocol::Request::parse(&verb, &uri, &headers, &body) {
            Ok(mut parsed) => {
                if parsed.service != "sqs" {
                    return Err(failure(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "Integration did not produce an SQS request",
                    ));
                }
                let result = if !parsed.input.is_object() {
                    Err(Error::new(
                        "InvalidParameterValue",
                        "Expected an SQS request object",
                    ))
                } else {
                    if parsed.input.get("QueueUrl").is_none() && uri.path() != "/" {
                        parsed.input["QueueUrl"] = json!(uri.path());
                    }
                    crate::sqs::handle(store, messages, &context, &parsed.action, parsed.input)
                        .await
                };
                (parsed.action, parsed.query, result)
            }
            Err(error) => (String::new(), !json_protocol, Err(error)),
        };
    let response = crate::protocol::respond("sqs", &action, query, result);
    let (parts, body) = response.into_parts();
    let body = axum::body::to_bytes(body, LIMIT)
        .await
        .map_err(|_| gateway())?;
    mapping::respond(
        request,
        api,
        method,
        integration,
        &body,
        &parts.headers,
        Some(parts.status.as_str()),
    )
}
