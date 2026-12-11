//! Data API and secret permissions use the shared IAM owner and policy evaluator.
use super::*;
use crate::{iam_identity, iam_policy};

pub(super) fn denied(ctx: &Context, action: &str, resource: &str) -> Error {
    Error {
        status: StatusCode::FORBIDDEN,
        ..Error::new(
            "AccessDeniedException",
            format!(
                "User: {} is not authorized to perform: {action} on resource: {resource}",
                ctx.identity
                    .as_ref()
                    .and_then(|v| v["Arn"].as_str())
                    .unwrap_or("unknown")
            ),
        )
    }
}

pub(super) async fn snapshot(
    store: &Store,
    ctx: &Context,
    services: Option<&Discovery>,
) -> Result<Option<Value>, Error> {
    let Some(identity) = &ctx.identity else {
        if ctx.access_key.starts_with("AKIA") || ctx.access_key.starts_with("ASIA") {
            return Err(Error {
                status: StatusCode::FORBIDDEN,
                ..Error::new(
                    "InvalidClientTokenId",
                    "The security token included in the request is invalid",
                )
            });
        }
        // Preserve the emulator's fake bootstrap credentials.
        return Ok(None);
    };
    if identity["Expiration"]
        .as_f64()
        .is_some_and(|v| v <= chrono::Utc::now().timestamp_millis() as f64 / 1000.0)
    {
        return Err(Error {
            status: StatusCode::FORBIDDEN,
            ..Error::new("ExpiredToken", "The local session has expired")
        });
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
    .ok_or_else(|| denied(ctx, "rds-data:*", "*"))?;
    let source = {
        let db = store.lock()?;
        let saved: Option<String> = db.query_row("SELECT source FROM rdsdata_iam_sources WHERE account=?1 AND partition=?2 AND identity_id=?3",params![ctx.account,ctx.partition(),id],|r|r.get(0)).optional()?;
        if let Some(source) = saved {
            source
        } else {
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
            // Colocated STS can issue sessions for an independently owned IAM role.
            let source = if local || (own_key && ctx.access_key.starts_with("AKIA")) {
                "local"
            } else {
                "iam"
            };
            db.execute("INSERT INTO rdsdata_iam_sources(account,partition,identity_id,source) VALUES(?1,?2,?3,?4)",params![ctx.account,ctx.partition(),id,source])?;
            source.to_owned()
        }
    };
    let snapshot = if source == "local" {
        iam_identity::snapshot(&*store.lock()?, ctx, id)?
    } else {
        iam_identity::remote(services, ctx, id)
            .await
            .map_err(|_| denied(ctx, "rds-data:*", "*"))?
    };
    if !snapshot["Entity"].is_object() {
        return Err(denied(ctx, "rds-data:*", "*"));
    }
    Ok(Some(snapshot))
}

pub(super) fn check(
    snapshot: &Value,
    ctx: &Context,
    action: &str,
    resource: &str,
    tags: &Value,
    policy: &Value,
) -> Result<(), Error> {
    let identity = ctx.identity.as_ref().expect("resolved caller");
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
    let mut allowed = false;
    for policy in snapshot["Policies"]
        .as_array()
        .ok_or_else(|| denied(ctx, action, resource))?
    {
        let (allow, deny) = iam_policy::evaluate(policy, action, resource, &conditions)?;
        if deny {
            return Err(denied(ctx, action, resource));
        }
        allowed |= allow;
    }
    let federation = identity["SessionType"] == "Federation";
    // STS currently rejects session policies for federation; only direct resource grants apply.
    if federation {
        allowed = false;
    }
    let boundary = if snapshot["Boundary"].is_null() {
        true
    } else {
        let (allow, deny) =
            iam_policy::evaluate(&snapshot["Boundary"], action, resource, &conditions)?;
        if deny {
            return Err(denied(ctx, action, resource));
        }
        allow
    };
    allowed &= boundary;
    if !policy.is_null() {
        for statement in iam_policy::statements(policy)? {
            if !iam_policy::applies(statement, action, resource, &conditions)? {
                continue;
            }
            let (principal, inverted) =
                match (statement.get("Principal"), statement.get("NotPrincipal")) {
                    (Some(value), None) => (value, false),
                    (None, Some(value)) => (value, true),
                    _ => return Err(Error::unsupported("Invalid secret policy principal")),
                };
            let principal = if principal.is_object() {
                let Some(aws) = principal.get("AWS") else {
                    continue;
                };
                aws
            } else {
                principal
            };
            let mut matched = false;
            let mut grant = false;
            for principal in iam_policy::strings(principal)? {
                let account = principal == ctx.account
                    || principal == format!("arn:{}:iam::{}:root", ctx.partition(), ctx.account);
                let direct = principal == "*" || identity["Arn"] == principal;
                let entity = snapshot["Entity"]["Arn"] == principal;
                matched |= account || direct || entity;
                grant |= if account {
                    allowed
                } else if direct {
                    true
                } else {
                    entity && boundary && !federation
                };
            }
            // AWS NotPrincipal denies apply to IAM principals with boundaries even if excluded.
            if statement["Effect"] == "Deny"
                && ((matched != inverted) || (inverted && !snapshot["Boundary"].is_null()))
            {
                return Err(denied(ctx, action, resource));
            }
            if statement["Effect"] == "Allow" && if inverted { !matched } else { grant } {
                allowed = true;
            }
        }
    }
    if allowed {
        Ok(())
    } else {
        Err(denied(ctx, action, resource))
    }
}
