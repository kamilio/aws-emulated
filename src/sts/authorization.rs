//! Issuance permissions share IAM evaluation; authentication APIs require no grant.
use super::*;
use crate::{iam_identity, iam_policy};

#[cfg(feature = "discovery")]
pub(super) async fn resolve(
    store: &Store,
    ctx: &Context,
    action: &str,
    services: Option<&crate::discovery::Discovery>,
) -> Result<Context, Error> {
    let mut ctx = ctx.clone();
    let session = ctx.identity.as_ref().and_then(|identity| identity["SessionType"].as_str());
    // Reject these credential types in handle_inner without consulting unrelated IAM state.
    if !matches!(action, "AssumeRole" | "GetFederationToken")
        || (action == "GetFederationToken" && session.is_some())
        || session == Some("Federation")
    {
        return Ok(ctx);
    }
    if let Some(snapshot) = iam_identity::resolve(store, &ctx, services, "sts_iam_sources")
        .await.map_err(|error| {
            if error.code == "AccessDeniedException" { denied(&error.message) } else { error }
        })?
    {
        ctx.identity.as_mut().expect("caller")["_StsPolicySnapshot"] = snapshot;
    }
    Ok(ctx)
}

pub(super) fn check(
    db: &Connection,
    ctx: &Context,
    actions: &[&str],
    resource: &str,
    input: &Value,
    role: Option<&Value>,
    source_identity: Option<&str>,
) -> Result<(), Error> {
    let snapshot = if let Some(id) = iam_identity::identity_id(ctx)? {
        let remote: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM sts_iam_sources WHERE account=?1 AND partition=?2 AND identity_id=?3 AND source='iam')",
            params![ctx.account, ctx.partition(), id], |row| row.get(0))?;
        let snapshot = if remote {
            ctx.identity.as_ref().and_then(|v| v.get("_StsPolicySnapshot"))
                .cloned().ok_or_else(|| denied("The caller's IAM policy owner is unavailable"))?
        } else {
            iam_identity::snapshot(db, ctx, id)?
        };
        if !snapshot["Entity"].is_object() {
            return Err(denied("The caller's IAM identity does not exist"));
        }
        snapshot
    } else {
        // Account roots have no IAM policy catalog. Trust still must grant access.
        json!({"Entity":ctx.identity,"Policies":[],"Boundary":null})
    };
    let mut conditions = iam_policy::context(ctx, &snapshot["Entity"]);
    conditions.insert("aws:resourceaccount".into(), json!(resource.split(':').nth(4).unwrap_or(&ctx.account)));
    conditions.insert("aws:principalisawsservice".into(), json!(false));
    for (field, key) in [("ExternalId", "sts:externalid"), ("RoleSessionName", "sts:rolesessionname")] {
        if let Some(value) = input.get(field) {
            conditions.insert(key.into(), value.clone());
        }
    }
    if let Some(value) = source_identity {
        conditions.insert("sts:sourceidentity".into(), json!(value));
    }
    let tags = session_tags(input)?;
    if !tags.is_empty() {
        conditions.insert("aws:tagkeys".into(), json!(tags.keys().collect::<Vec<_>>()));
        for (key, value) in tags {
            conditions.insert(format!("aws:requesttag/{}", key.to_lowercase()), json!(value));
        }
    }
    let transitive: Vec<_> = input.as_object().expect("validated input").iter()
        .filter(|(key, _)| key.starts_with("TransitiveTagKeys.member."))
        .map(|(_, value)| value.clone()).collect();
    if !transitive.is_empty() {
        conditions.insert("sts:transitivetagkeys".into(), json!(transitive));
    }
    let policy = if let Some(role) = role {
        for tag in role["Tags"].as_array().into_iter().flatten() {
            if let Some(key) = tag["Key"].as_str() {
                for prefix in ["aws:resourcetag/", "iam:resourcetag/"] {
                    conditions.insert(format!("{prefix}{}", key.to_lowercase()), tag["Value"].clone());
                }
            }
        }
        let policy: Value = serde_json::from_str(required(role, "AssumeRolePolicyDocument")?)?;
        let mut statements: Vec<_> = iam_policy::statements(&policy)?.into_iter().cloned().collect();
        for statement in &mut statements {
            // A trust policy's Resource is implicitly the role that owns it.
            statement.as_object_mut().ok_or_else(|| invalid("Invalid trust statement"))?
                .insert("Resource".into(), json!(resource));
        }
        json!({"Statement":statements})
    } else {
        Value::Null
    };
    for action in actions {
        if !iam_policy::grants(&snapshot, ctx, action, resource, &conditions, &policy, role.is_some())?
            || (role.is_some() && resource.split(':').nth(4) != Some(ctx.account.as_str())
                && !iam_policy::grants(&snapshot, ctx, action, resource, &conditions, &Value::Null, false)?)
        {
            return Err(denied(&format!("The caller is not authorized to perform {action} on {resource}")));
        }
    }
    Ok(())
}

