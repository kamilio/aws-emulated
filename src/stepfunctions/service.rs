//! Scheduler and EventBridge starts retain the target execution role.
use super::*;

fn source(ctx: &Context, input: &Value) -> Result<(), Error> {
    let service = required(input,"Service")?;
    let prefix = format!("arn:{}:{service}:{}:{}:{}",ctx.partition(),ctx.region,ctx.account,
        match service { "scheduler" => "schedule-group/", "events" => "rule/", _ => "" });
    if crate::iam_identity::identity_id(ctx)?.is_some() || ctx.identity.is_some()
        || !matches!(service,"scheduler" | "events")
        || !input["SourceArn"].as_str().and_then(|v|v.strip_prefix(&prefix)).is_some_and(|v|!v.is_empty() && (service != "scheduler" || !v.contains('/')))
    { return Err(crate::iam_identity::access_denied(ctx,"states:StartExecution","*")); }
    Ok(())
}

pub(crate) fn start(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    source(ctx,input)?;
    let caller = Context { identity: Some(crate::service_role::identity(db,ctx,input).map_err(|mut e| { if input["Service"] == "events" && e.code == "AccessDenied" { e.code = "FailedToAssumeRole".into(); } e })?), ..ctx.clone() };
    request(db,&caller,"StartExecution",input)
}

#[cfg(feature = "discovery")]
pub(crate) async fn context(store: &Store, ctx: &Context, input: &Value, services: Option<&crate::discovery::Discovery>) -> Result<Context, Error> {
    source(ctx,input)?;
    let caller = Context { identity: Some(crate::service_role::resolve(store,ctx,input,services).await.map_err(|mut e| { if input["Service"] == "events" && e.code == "AccessDenied" { e.code = "FailedToAssumeRole".into(); } e })?), ..ctx.clone() };
    authorization::resolve(store,&caller,services).await
}

#[cfg(feature = "discovery")]
pub async fn start_discovered(store: &Store, ctx: &Context, input: &Value, services: Option<&crate::discovery::Discovery>) -> Result<Value, Error> {
    let caller = context(store,ctx,input,services).await?;
    handle(store,&caller,"StartExecution",input)
}
