use super::*;

#[allow(clippy::too_many_arguments)]
pub(super) async fn invoke(
    store: &Store,
    runtimes: &std::sync::Arc<crate::lambda::Runtimes>,
    request: &Request<'_>,
    api: &Value,
    method: &Value,
    integration: &Value,
    target: &str,
) -> Result<Response, Error> {
    let arn = validation::lambda_arn(target)?;
    let (_, _, headers, body) =
        integration_request(request, api, integration, request.ctx.endpoint.clone())?;
    let invocation_type = headers
        .get("x-amz-invocation-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("RequestResponse");
    let limit = if invocation_type == "Event" { 1 } else { 6 } * 1024 * 1024;
    let rejected = || {
        failure(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Lambda invocation rejected",
        )
    };
    if body.len() > limit {
        return Err(rejected());
    }
    let payload = if body.is_empty() {
        json!({})
    } else {
        serde_json::from_slice::<Value>(&body).map_err(|_| rejected())?
    };
    let mut context = request.ctx.clone();
    if let Some(region) = target.split(':').nth(3).filter(|v| !v.is_empty()) {
        context.region = region.into();
    }
    if let Some(role) = integration["credentials"].as_str() {
        context.account = validation::role_account(role)?.into();
    }
    let mut input = json!({"FunctionName":arn,"InvocationType":invocation_type,"Payload":payload});
    for (header, field) in [
        ("x-amz-client-context", "ClientContext"),
        ("x-amz-log-type", "LogType"),
    ] {
        if let Some(value) = headers.get(header).and_then(|v| v.to_str().ok()) {
            input[field] = json!(value);
        }
    }
    let invocation = {
        let db = store.lock()?;
        crate::lambda::ServiceInvocation::prepare(&db, &context, &input, None)
            .map_err(|_| rejected())?
    };
    let output = if invocation.asynchronous {
        invocation
            .enqueue(&*store.lock()?, request.id)
            .map_err(|_| rejected())?
    } else {
        let runtimes = runtimes.clone();
        let id = request.id.to_owned();
        // Accepted synchronous functions continue after the gateway's timeout.
        tokio::spawn(async move { invocation.invoke_response(&runtimes, &id).await })
            .await
            .map_err(|_| gateway())?
            .map_err(|_| rejected())?
    };
    let body = output
        .get("Payload")
        .map(serde_json::to_vec)
        .transpose()?
        .unwrap_or_default();
    let error = output
        .get("FunctionError")
        .and_then(Value::as_str)
        .map(|signal| output["Payload"]["errorMessage"].as_str().unwrap_or(signal));
    let mut headers = HeaderMap::new();
    headers.insert(
        "content-type",
        "application/json".parse().expect("content type"),
    );
    headers.insert("x-amzn-requestid", request.id.parse().expect("request ID"));
    for (field, header) in [
        ("ExecutedVersion", "x-amz-executed-version"),
        ("FunctionError", "x-amz-function-error"),
        ("LogResult", "x-amz-log-result"),
    ] {
        if let Some(value) = output.get(field).and_then(Value::as_str) {
            headers.insert(header, value.parse().map_err(|_| gateway())?);
        }
    }
    // Successful calls always use the default response. Only actual function
    // errors match selectionPattern; a successful error-shaped value is data.
    mapping::respond(request, api, method, integration, &body, &headers, error)
}
