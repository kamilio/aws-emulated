use super::*;
use crate::{Context, Store};
#[cfg(feature = "discovery")]
use serde_json::json;
#[cfg(feature = "discovery")]
use std::time::Duration;

// REST and HTTP APIs share Lambda admission and transport semantics. Function errors
// remain response data so each integration can apply its own error mapping.
pub(crate) async fn invoke(
    store: &Store,
    #[cfg(feature = "lambda")] runtimes: &std::sync::Arc<crate::lambda::Runtimes>,
    local: bool,
    request_id: &str,
    context: &Context,
    input: &Value,
    #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
) -> Result<Value, Error> {
    #[cfg(not(feature = "lambda"))]
    let _ = (store, request_id);
    if local {
        #[cfg(feature = "lambda")]
        {
            let invocation =
                crate::lambda::ServiceInvocation::prepare(&*store.lock()?, context, input, None)?;
            if invocation.asynchronous {
                return invocation.enqueue(&*store.lock()?, request_id);
            }
            let runtimes = runtimes.clone();
            let id = request_id.to_owned();
            // Dropping the gateway request must not cancel accepted execution.
            return tokio::spawn(async move { invocation.invoke_response(&runtimes, &id).await })
                .await
                .map_err(|_| gateway())?;
        }
        #[cfg(not(feature = "lambda"))]
        return Err(failure(
            StatusCode::NOT_IMPLEMENTED,
            "Lambda module is disabled",
        ));
    }
    #[cfg(not(feature = "discovery"))]
    {
        let _ = (context, input);
        Err(failure(
            StatusCode::NOT_IMPLEMENTED,
            "Service discovery is disabled",
        ))
    }
    #[cfg(feature = "discovery")]
    {
        let invocation_type = input["InvocationType"]
            .as_str()
            .unwrap_or("RequestResponse");
        if !matches!(invocation_type, "RequestResponse" | "Event") {
            return Err(Error::new(
                "BadRequestException",
                "Invalid Lambda invocation type",
            ));
        }
        // HTTP Invoke ignores ClientContext on Event; service invocations have
        // always validated it before admission, including asynchronous calls.
        if let Some(encoded) = input["ClientContext"].as_str() {
            if encoded.len() > 3583 {
                return Err(Error::new(
                    "BadRequestException",
                    "ClientContext exceeds 3583 encoded bytes",
                ));
            }
            let raw = STANDARD
                .decode(encoded)
                .map_err(|_| Error::new("BadRequestException", "Invalid ClientContext"))?;
            if !serde_json::from_slice::<Value>(&raw).is_ok_and(|v| v.is_object()) {
                return Err(Error::new(
                    "BadRequestException",
                    "ClientContext must be a JSON object",
                ));
            }
        }
        let mut endpoint = services.ok_or_else(gateway)?.endpoint("lambda")?;
        endpoint
            .path_segments_mut()
            .map_err(|_| gateway())?
            .extend([
                "2015-03-31",
                "functions",
                input["FunctionName"].as_str().ok_or_else(gateway)?,
                "invocations",
            ]);
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(2))
            .timeout(Duration::from_secs(910))
            .build()
            .map_err(|_| gateway())?;
        let mut call = client.post(endpoint)
            .header("authorization", format!("AWS4-HMAC-SHA256 Credential={}/19700101/{}/lambda/aws4_request, SignedHeaders=host, Signature=local",context.account,context.region))
            .header("content-type", "application/json")
            .header("x-amz-invocation-type", invocation_type)
            .body(serde_json::to_vec(&input["Payload"])?);
        for (field, header) in [
            ("ClientContext", "x-amz-client-context"),
            ("LogType", "x-amz-log-type"),
        ] {
            if let Some(value) = input[field].as_str() {
                call = call.header(header, value);
            }
        }
        // Keep the HTTP call alive after a gateway timeout, just as for the
        // colocated invocation. No automatic retry: a lost reply can follow a
        // successful function execution or durable asynchronous admission.
        tokio::spawn(async move {
            let mut response = call.send().await.map_err(|_| gateway())?;
            let status = response.status();
            if !matches!(status, StatusCode::OK | StatusCode::ACCEPTED) {
                return Err(gateway());
            }
            let mut output = json!({"StatusCode":status.as_u16()});
            for (header, field) in [
                ("x-amz-executed-version", "ExecutedVersion"),
                ("x-amz-function-error", "FunctionError"),
                ("x-amz-log-result", "LogResult"),
            ] {
                if let Some(value) = response.headers().get(header) {
                    output[field] = json!(value.to_str().map_err(|_| gateway())?);
                }
            }
            let mut body = Vec::new();
            while let Some(chunk) = response.chunk().await.map_err(|_| gateway())? {
                if body.len() + chunk.len() > LIMIT {
                    return Err(gateway());
                }
                body.extend_from_slice(&chunk);
            }
            if status == StatusCode::OK {
                output["Payload"] = serde_json::from_slice(&body).map_err(|_| gateway())?;
            }
            Ok(output)
        })
        .await
        .map_err(|_| gateway())?
    }
}
