use super::*;

pub(super) async fn invoke(
    store: &Store,
    ctx: &Context,
    runtimes: &crate::lambda::Runtimes,
    arn: &str,
    parameters: &Value,
    request_id: &str,
) -> Result<(), Error> {
    let mut input = json!({"FunctionName": arn});
    for key in ["Qualifier", "ClientContext"] {
        if let Some(value) = parameters.get(key) {
            input[key] = value.clone();
        }
    }
    if let Some(payload) = parameters.get("Payload") {
        let payload = payload
            .as_str()
            .ok_or_else(|| invalid("Invalid Lambda Payload"))?;
        let payload = STANDARD
            .decode(payload)
            .map_err(|_| invalid("Invalid Lambda Payload"))?;
        if !payload.is_empty() {
            input["Payload"] = serde_json::from_slice(&payload).map_err(|_| {
                Error::new(
                    "InvalidRequestContentException",
                    "Invocation payload must be JSON",
                )
            })?;
        }
    }
    let invocation =
        crate::lambda::ServiceInvocation::prepare(&*store.lock()?, ctx, &input, None)?;
    invocation.invoke(runtimes, request_id).await.map(|_| ())
}
