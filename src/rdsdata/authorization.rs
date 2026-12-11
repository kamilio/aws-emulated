//! Database-resource permissions use the shared IAM evaluator.
use super::*;
pub(super) use crate::iam_identity::access_denied as denied;
use crate::iam_policy;

pub(super) fn check(
    snapshot: &Value,
    ctx: &Context,
    action: &str,
    resource: &str,
    tags: &Value,
    policy: &Value,
) -> Result<(), Error> {
    let mut conditions = iam_policy::context(ctx, &snapshot["Entity"]);
    conditions.insert("aws:resourceaccount".into(), json!(ctx.account));
    let mut keys = Vec::new();
    for (key, value) in tags.as_object().into_iter().flatten() {
        conditions.insert(
            format!("aws:resourcetag/{}", key.to_lowercase()),
            value.clone(),
        );
        keys.push(json!(key));
    }
    for tag in tags.as_array().into_iter().flatten() {
        if let Some(key) = tag["Key"].as_str() {
            conditions.insert(
                format!("aws:resourcetag/{}", key.to_lowercase()),
                tag["Value"].clone(),
            );
            keys.push(json!(key));
        }
    }
    conditions.insert("aws:tagkeys".into(), json!(keys));
    if iam_policy::grants(snapshot, ctx, action, resource, &conditions, policy, false)? {
        Ok(())
    } else {
        Err(denied(ctx, action, resource))
    }
}
