use super::*;

// All REST Lambda paths share ownership and admission semantics. Function errors
// remain response data so each integration can apply its own error mapping.
pub(super) async fn invoke(
    store: &Store,
    #[cfg(feature = "lambda")] runtimes: &std::sync::Arc<crate::lambda::Runtimes>,
    request: &Request<'_>,
    context: &Context,
    input: &Value,
    #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
) -> Result<Value, Error> {
    let local = local_backend(&*store.lock()?, request.aid, "lambda")?;
    crate::gateway::invoke_lambda(
        store,
        #[cfg(feature = "lambda")]
        runtimes,
        local,
        request.id,
        context,
        input,
        #[cfg(feature = "discovery")]
        services,
    )
    .await
}
