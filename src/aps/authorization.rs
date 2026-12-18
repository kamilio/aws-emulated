//! Current AMP identity grants, including independently owned IAM policies.
use super::*;
use crate::{iam_identity, iam_policy};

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
    Ok(Some(id))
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
        "CreateWorkspace" | "ListWorkspaces" | "CreateScraper" | "ListScrapers"
        | "GetDefaultScraperConfiguration" => "*".to_owned(),
        "TagResource" | "UntagResource" | "ListTagsForResource" => {
            let value = required(input, "resourceArn")?;
            resource_ids(ctx, value)?;
            value.to_owned()
        }
        "DescribeScraper" | "UpdateScraper" | "DeleteScraper"
        | "DescribeScraperLoggingConfiguration" | "UpdateScraperLoggingConfiguration"
        | "DeleteScraperLoggingConfiguration" => arn(ctx, &format!("scraper/{}", required(input, "scraperId")?)),
        "DescribeAnomalyDetector" | "PutAnomalyDetector" | "DeleteAnomalyDetector" =>
            arn(ctx, &format!("anomalydetector/{}/{}", required(input, "workspaceId")?, required(input, "anomalyDetectorId")?)),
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
        let (id, resource_kind) = resource_ids(ctx, &resource)?;
        let document: Option<String> = if let Resource::Scraper = resource_kind {
            db.query_row("SELECT json_extract(document,'$.tags') FROM aps_scrapers WHERE account=?1 AND region=?2 AND id=?3",params![ctx.account,ctx.region,id],|r|r.get(0)).optional()?
        } else if let Resource::Detector(key) = resource_kind {
            db.query_row("SELECT json_extract(document,'$.tags') FROM aps_detectors WHERE account=?1 AND region=?2 AND workspace=?3 AND id=?4",params![ctx.account,ctx.region,id,key],|r|r.get(0)).optional()?
        } else if let Resource::Namespace(name) = resource_kind {
            db.query_row("SELECT json_extract(document,'$.tags') FROM aps_namespaces WHERE account=?1 AND region=?2 AND workspace=?3 AND name=?4",params![ctx.account,ctx.region,id,name],|r|r.get(0)).optional()?
        } else {
            db.query_row(
                "SELECT json_extract(document,'$.tags') FROM aps_workspaces WHERE account=?1 AND region=?2 AND id=?3",
                params![ctx.account, ctx.region, id],
                |r| r.get(0),
            )
            .optional()?
        };
        document
            .map(|s| serde_json::from_str::<Value>(&s))
            .transpose()?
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
    if !iam_policy::grants(&snapshot, ctx, &operation, &resource, &context, &Value::Null, false)? {
        return Err(denied(ctx, &operation, &resource));
    }
    if matches!(action, "CreateWorkspace" | "CreateScraper" | "CreateRuleGroupsNamespace" | "CreateAnomalyDetector")
        && input["tags"].as_object().is_some_and(|v| !v.is_empty())
    {
        if !iam_policy::grants(&snapshot, ctx, "aps:TagResource", &resource, &context, &Value::Null, false)? {
            return Err(denied(ctx, "aps:TagResource", &resource));
        }
    }
    Ok(())
}
