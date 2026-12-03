use super::*;

#[allow(clippy::too_many_arguments)]
pub(super) async fn invoke(
    store: &Store,
    #[cfg(feature = "sqs")] messages: &tokio::sync::Notify,
    request: &Request<'_>,
    api: &Value,
    method: &Value,
    integration: &Value,
    target: &str,
    #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
) -> Result<Response, Error> {
    let (region, service, mode, target) = validation::aws_uri(target)?;
    let service = if service == "sync-states" {
        "states"
    } else {
        service
    };
    let (enabled, prefix) = match service {
        "sqs" => (cfg!(feature = "sqs"), "AmazonSQS"),
        "dynamodb" => (cfg!(feature = "dynamodb"), "DynamoDB_20120810"),
        "states" => (cfg!(feature = "stepfunctions"), "AWSStepFunctions"),
        _ => unreachable!("validated service"),
    };
    let local = local_backend(&*store.lock()?, request.aid, service)?;
    if local && !enabled {
        return Err(failure(
            StatusCode::NOT_IMPLEMENTED,
            &format!("{service} module is disabled"),
        ));
    }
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
    let json_protocol = service != "sqs"
        || headers.contains_key("x-amz-target")
        || headers
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.starts_with("application/x-amz-json-"));
    let body = if json_protocol {
        if let Some(action) = action {
            headers.insert(
                "x-amz-target",
                format!("{prefix}.{action}")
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
    let (action, query, result) = match crate::protocol::Request::parse(
        &verb, &uri, &headers, &body,
    ) {
        Ok(mut parsed) => {
            if parsed.service != service {
                return Err(failure(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "Integration request targets a different AWS service",
                ));
            }
            let result = if !parsed.input.is_object() {
                Err(Error::new(
                    "InvalidParameterValue",
                    "Expected an AWS service request object",
                ))
            } else {
                let implicit_queue =
                    service == "sqs" && parsed.input.get("QueueUrl").is_none() && uri.path() != "/";
                if implicit_queue {
                    parsed.input["QueueUrl"] = json!(uri.path());
                }
                if !local {
                    #[cfg(not(feature = "discovery"))]
                    {
                        return Err(failure(
                            StatusCode::NOT_IMPLEMENTED,
                            "Service discovery is disabled",
                        ));
                    }
                    #[cfg(feature = "discovery")]
                    {
                        let mut endpoint = services
                            .ok_or_else(gateway)?
                            .endpoint(service)
                            .map_err(|_| gateway())?;
                        endpoint.set_path(uri.path());
                        endpoint.set_query(uri.query());
                        // The integration role and region select the backend scope.
                        // Client or mapped credentials must not override that selection.
                        for name in [
                            "authorization",
                            "x-amz-security-token",
                            "host",
                            "content-length",
                            "transfer-encoding",
                            "connection",
                        ] {
                            headers.remove(name);
                        }
                        let body = if implicit_queue && !parsed.query {
                            serde_json::to_vec(&parsed.input)?
                        } else {
                            body
                        };
                        let client = reqwest::Client::builder()
                            .no_proxy()
                            .redirect(reqwest::redirect::Policy::none())
                            .connect_timeout(Duration::from_secs(2))
                            .build()
                            .map_err(|_| gateway())?;
                        let mut response = client.request(verb.clone(), endpoint).headers(headers)
                                .header("authorization", format!("AWS4-HMAC-SHA256 Credential={}/19700101/{}/{service}/aws4_request, SignedHeaders=host, Signature=local",context.account,context.region))
                                .body(body).send().await.map_err(|_| gateway())?;
                        let status = response.status();
                        let headers = response.headers().clone();
                        let mut output = Vec::new();
                        while let Some(chunk) = response.chunk().await.map_err(|_| gateway())? {
                            if output.len() + chunk.len() > LIMIT {
                                return Err(gateway());
                            }
                            output.extend_from_slice(&chunk);
                        }
                        return mapping::respond(
                            request,
                            api,
                            method,
                            integration,
                            &output,
                            &headers,
                            Some(status.as_str()),
                        );
                    }
                }
                match service {
                    #[cfg(feature = "sqs")]
                    "sqs" => {
                        crate::sqs::handle(store, messages, &context, &parsed.action, parsed.input)
                            .await
                    }
                    #[cfg(feature = "dynamodb")]
                    "dynamodb" => {
                        crate::dynamodb::handle(store, &context, &parsed.action, &parsed.input)
                    }
                    #[cfg(feature = "stepfunctions")]
                    "states" => {
                        crate::stepfunctions::dispatch(
                            store,
                            &context,
                            &parsed.action,
                            &parsed.input,
                        )
                        .await
                    }
                    _ => unreachable!("enabled service"),
                }
            };
            (parsed.action, parsed.query, result)
        }
        Err(error) => (String::new(), !json_protocol, Err(error)),
    };
    let response = crate::protocol::respond(service, &action, query, result);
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
