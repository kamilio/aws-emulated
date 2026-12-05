//! Current AMP identity grants, including independently owned IAM policies.
use super::*;
use crate::{iam_identity, iam_policy};
use std::collections::BTreeMap;

fn denied(ctx: &Context, action: &str, resource: &str) -> Error {
    let mut error = Error::new(
        "AccessDeniedException",
        format!(
            "User: {} is not authorized to perform: {action} on resource: {resource}",
            ctx.identity
                .as_ref()
                .and_then(|v| v["Arn"].as_str())
                .unwrap_or("unknown")
        ),
    );
    error.status = axum::http::StatusCode::FORBIDDEN;
    error
}
fn identity(ctx: &Context) -> Result<Option<&str>, Error> {
    let Some(identity) = &ctx.identity else {
        if ctx.access_key.starts_with("AKIA") || ctx.access_key.starts_with("ASIA") {
            let mut error = Error::new(
                "InvalidClientTokenId",
                "The security token included in the request is invalid",
            );
            error.status = axum::http::StatusCode::FORBIDDEN;
            return Err(error);
        }
        return Ok(None);
    };
    if identity["Expiration"]
        .as_f64()
        .is_some_and(|expiry| expiry <= chrono::Utc::now().timestamp_millis() as f64 / 1000.0)
    {
        let mut error = Error::new("ExpiredToken", "The local session has expired");
        error.status = axum::http::StatusCode::FORBIDDEN;
        return Err(error);
    }
    if identity["Arn"]
        .as_str()
        .is_some_and(|v| v.ends_with(":root"))
    {
        return Ok(None);
    }
    let id = if identity["SessionType"] == "Federation" {
        identity["IssuerId"].as_str()
    } else {
        identity["UserId"]
            .as_str()
            .and_then(|v| v.split(':').next())
    }
    .ok_or_else(|| denied(ctx, "aps:*", "*"))?;
    Ok((id != ctx.account).then_some(id))
}

pub(super) async fn resolve(
    store: &Store,
    services: Option<&crate::discovery::Discovery>,
    ctx: &Context,
) -> Result<Context, Error> {
    let Some(id) = identity(ctx)? else {
        return Ok(ctx.clone());
    };
    let source = {
        let db = store.lock()?;
        let saved: Option<String> = db.query_row("SELECT source FROM aps_iam_sources WHERE account=?1 AND partition=?2 AND identity_id=?3",params![ctx.account,ctx.partition(),id],|r|r.get(0)).optional()?;
        match saved {
            Some(source) => source,
            None => {
                let local = iam_identity::snapshot(&db, ctx, id)?["Entity"].is_object();
                let credentials: bool = db.query_row(
                    "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='local_credentials')",
                    [],
                    |r| r.get(0),
                )?;
                let own_key = credentials
                    && db.query_row(
                        "SELECT EXISTS(SELECT 1 FROM local_credentials WHERE id=?1)",
                        [&ctx.access_key],
                        |r| r.get::<_, bool>(0),
                    )?;
                // A local STS session does not make this process the IAM owner.
                let source = if local || (own_key && ctx.access_key.starts_with("AKIA")) {
                    "local"
                } else {
                    "iam"
                };
                db.execute("INSERT INTO aps_iam_sources(account,partition,identity_id,source) VALUES(?1,?2,?3,?4)",params![ctx.account,ctx.partition(),id,source])?;
                source.to_owned()
            }
        }
    };
    let mut ctx = ctx.clone();
    if source == "iam" {
        // Evidence belongs only to this request; no policy documents are cached in AMP storage.
        let snapshot = iam_identity::remote(services, &ctx, id)
            .await
            .map_err(|_| denied(&ctx, "aps:*", "*"))?;
        ctx.identity.as_mut().expect("caller")["_ApsPolicySnapshot"] = snapshot;
    }
    Ok(ctx)
}

pub(super) fn check(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<(), Error> {
    let Some(id) = identity(ctx)? else {
        return Ok(());
    };
    let remote:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM aps_iam_sources WHERE account=?1 AND partition=?2 AND identity_id=?3 AND source='iam')",params![ctx.account,ctx.partition(),id],|r|r.get(0))?;
    let snapshot = if remote {
        ctx.identity
            .as_ref()
            .and_then(|v| v.get("_ApsPolicySnapshot"))
            .cloned()
            .ok_or_else(|| denied(ctx, &format!("aps:{action}"), "*"))?
    } else {
        iam_identity::snapshot(db, ctx, id)?
    };
    if !snapshot["Entity"].is_object() {
        return Err(denied(ctx, &format!("aps:{action}"), "*"));
    }
    let mut context = iam_policy::context(ctx, &snapshot["Entity"]);
    context.insert("aws:resourceaccount".into(), json!(ctx.account));
    let mut keys = Vec::new();
    if let Some(tags) = input["tags"].as_object() {
        for (key, value) in tags {
            context.insert(
                format!("aws:requesttag/{}", key.to_lowercase()),
                value.clone(),
            );
            keys.push(json!(key));
        }
    }
    if let Some(tags) = input["tagKeys"].as_array() {
        keys.extend(tags.iter().cloned());
    }
    if !keys.is_empty() {
        context.insert("aws:tagkeys".into(), json!(keys));
    }
    let resource = match action {
        "CreateWorkspace" | "ListWorkspaces" => "*".to_owned(),
        "TagResource" | "UntagResource" | "ListTagsForResource" => {
            let value = required(input, "resourceArn")?;
            resource_ids(ctx, value)?;
            value.to_owned()
        }
        "CreateRuleGroupsNamespace"
        | "DescribeRuleGroupsNamespace"
        | "PutRuleGroupsNamespace"
        | "DeleteRuleGroupsNamespace" => arn(
            ctx,
            &format!(
                "rulegroupsnamespace/{}/{}",
                required(input, "workspaceId")?,
                required(input, "name")?
            ),
        ),
        _ => arn(
            ctx,
            &format!("workspace/{}", required(input, "workspaceId")?),
        ),
    };
    // Read tags directly from the same transaction that checks and changes the resource.
    let resource_tags = if resource == "*" {
        Value::Null
    } else {
        let (id, name) = resource_ids(ctx, &resource)?;
        let document: Option<String> = if let Some(name) = name {
            db.query_row("SELECT document FROM aps_namespaces WHERE account=?1 AND region=?2 AND workspace=?3 AND name=?4",params![ctx.account,ctx.region,id,name],|r|r.get(0)).optional()?
        } else {
            db.query_row(
                "SELECT document FROM aps_workspaces WHERE account=?1 AND region=?2 AND id=?3",
                params![ctx.account, ctx.region, id],
                |r| r.get(0),
            )
            .optional()?
        };
        document
            .map(|s| serde_json::from_str::<Value>(&s))
            .transpose()?
            .map(|v| v["tags"].clone())
            .unwrap_or(Value::Null)
    };
    if let Some(tags) = resource_tags.as_object() {
        for (key, value) in tags {
            context.insert(
                format!("aws:resourcetag/{}", key.to_lowercase()),
                value.clone(),
            );
        }
    }
    let operation = format!("aps:{action}");
    if !allowed(&snapshot, &operation, &resource, &context)? {
        return Err(denied(ctx, &operation, &resource));
    }
    if matches!(action, "CreateWorkspace" | "CreateRuleGroupsNamespace")
        && input["tags"].as_object().is_some_and(|v| !v.is_empty())
    {
        if !allowed(&snapshot, "aps:TagResource", &resource, &context)? {
            return Err(denied(ctx, "aps:TagResource", &resource));
        }
    }
    Ok(())
}
fn allowed(
    snapshot: &Value,
    action: &str,
    resource: &str,
    context: &BTreeMap<String, Value>,
) -> Result<bool, Error> {
    let mut granted = false;
    for policy in snapshot["Policies"]
        .as_array()
        .ok_or_else(|| Error::internal("Invalid IAM snapshot"))?
    {
        let (allow, deny) = iam_policy::evaluate(policy, action, resource, context)?;
        if deny {
            return Ok(false);
        }
        granted |= allow;
    }
    if !snapshot["Boundary"].is_null() {
        let (allow, deny) = iam_policy::evaluate(&snapshot["Boundary"], action, resource, context)?;
        granted &= allow && !deny;
    }
    Ok(granted)
}
