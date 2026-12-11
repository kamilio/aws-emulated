//! Authorize public actions before reading values or changing service-owned state.
use super::*;
use crate::{iam_identity, iam_policy};

fn denied(ctx: &Context, action: &str, resource: &str) -> Error {
    let mut error = iam_identity::access_denied(ctx, &format!("secretsmanager:{action}"), resource);
    error.status = axum::http::StatusCode::BAD_REQUEST;
    error
}

#[cfg(feature = "discovery")]
pub(super) async fn resolve(
    store: &Store,
    ctx: &Context,
    services: Option<&crate::discovery::Discovery>,
) -> Result<Context, Error> {
    let mut ctx = ctx.clone();
    if let Some(snapshot) =
        iam_identity::resolve(store, &ctx, services, "secretsmanager_iam_sources")
            .await
            .map_err(|mut e| {
                if e.code == "AccessDeniedException" {
                    e.status = axum::http::StatusCode::BAD_REQUEST;
                }
                e
            })?
    {
        ctx.identity.as_mut().expect("caller")["_SecretsPolicySnapshot"] = snapshot;
    }
    Ok(ctx)
}

pub(super) fn check(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<(), Error> {
    if iam_identity::identity_id(ctx)?.is_none() || action == "CreateSecret" {
        return Ok(());
    }
    let metadata = input["SecretId"].as_str().map(|id| load(db, ctx, id));
    // Deny before exposing whether a scoped secret exists.
    let absent = json!({"ARN":input["SecretId"].as_str().map(|id| if id.starts_with("arn:") { id.to_owned() } else { format!("arn:{}:secretsmanager:{}:{}:secret:{id}-??????",ctx.partition(),ctx.region,ctx.account) }).unwrap_or("*".into())});
    let secret = metadata
        .as_ref()
        .and_then(|v| v.as_ref().ok())
        .unwrap_or(&absent);
    check_secret(db, ctx, action, input, secret)?;
    if let Some(metadata) = metadata {
        metadata?;
    }
    if action == "BatchGetSecretValue" && input.get("Filters").is_some() {
        check_secret(db, ctx, "ListSecrets", input, &json!({"ARN":"*"}))?;
    }
    Ok(())
}

pub(super) fn check_secret(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
    secret: &Value,
) -> Result<(), Error> {
    let Some(id) = iam_identity::identity_id(ctx)? else {
        return Ok(());
    };
    let remote:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM secretsmanager_iam_sources WHERE account=?1 AND partition=?2 AND identity_id=?3 AND source='iam')",params![ctx.account,ctx.partition(),id],|r|r.get(0))?;
    let snapshot = if remote {
        ctx.identity
            .as_ref()
            .and_then(|v| v.get("_SecretsPolicySnapshot"))
            .cloned()
            .ok_or_else(|| denied(ctx, action, "*"))?
    } else {
        iam_identity::snapshot(db, ctx, id)?
    };
    let arn = required(secret, "ARN")?;
    if !snapshot["Entity"].is_object() {
        return Err(denied(ctx, action, arn));
    }
    let mut context = iam_policy::context(ctx, &snapshot["Entity"]);
    context.insert("aws:resourceaccount".into(), json!(ctx.account));
    context.insert("secretsmanager:secretid".into(), json!(arn));
    context.insert(
        "secretsmanager:secretprimaryregion".into(),
        secret
            .get("PrimaryRegion")
            .cloned()
            .unwrap_or_else(|| json!(ctx.region)),
    );
    for tag in secret["Tags"].as_array().into_iter().flatten() {
        if let Some(key) = tag["Key"].as_str() {
            for prefix in ["aws:resourcetag/", "secretsmanager:resourcetag/"] {
                context.insert(
                    format!("{prefix}{}", key.to_lowercase()),
                    tag["Value"].clone(),
                );
            }
        }
    }
    let mut keys = Vec::new();
    for tag in input["Tags"].as_array().into_iter().flatten() {
        if let Some(key) = tag["Key"].as_str() {
            context.insert(
                format!("aws:requesttag/{}", key.to_lowercase()),
                tag["Value"].clone(),
            );
            keys.push(json!(key));
        }
    }
    if let Some(tags) = input["TagKeys"].as_array() {
        keys.extend(tags.iter().cloned());
    }
    if !keys.is_empty() {
        context.insert("aws:tagkeys".into(), json!(keys));
    }
    for field in [
        "Name",
        "Description",
        "KmsKeyId",
        "VersionId",
        "VersionStage",
        "BlockPublicPolicy",
        "ForceDeleteWithoutRecovery",
        "RecoveryWindowInDays",
        "ForceOverwriteReplicaSecret",
    ] {
        if let Some(value) = input.get(field) {
            context.insert(
                format!("secretsmanager:{}", field.to_lowercase()),
                value.clone(),
            );
        }
    }
    if action == "DeleteSecret" {
        context
            .entry("secretsmanager:forcedeletewithoutrecovery".into())
            .or_insert(json!(false));
        context
            .entry("secretsmanager:recoverywindowindays".into())
            .or_insert(json!(30));
    }
    if let Some(regions) = input["AddReplicaRegions"].as_array() {
        context.insert(
            "secretsmanager:addreplicaregions".into(),
            json!(
                regions
                    .iter()
                    .filter_map(|r| r.get("Region"))
                    .collect::<Vec<_>>()
            ),
        );
    }
    let resource_policy = secret["ResourcePolicy"]
        .as_str()
        .map(serde_json::from_str::<Value>)
        .transpose()?
        .unwrap_or(Value::Null);
    let mut actions = vec![action];
    if action == "CreateSecret" {
        if input["Tags"].as_array().is_some_and(|v| !v.is_empty()) {
            actions.push("TagResource");
        }
        if input["AddReplicaRegions"]
            .as_array()
            .is_some_and(|v| !v.is_empty())
        {
            actions.push("ReplicateSecretToRegions");
        }
    }
    if action == "ValidateResourcePolicy" {
        actions.push("PutResourcePolicy");
    }
    for action in actions {
        if !iam_policy::grants(
            &snapshot,
            ctx,
            &format!("secretsmanager:{action}"),
            arn,
            &context,
            &resource_policy,
            false,
        )? {
            return Err(denied(ctx, action, arn));
        }
    }
    Ok(())
}
