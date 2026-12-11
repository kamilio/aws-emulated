//! Current SQS identity grants, including independently owned IAM policies.
use super::*;
use crate::{iam_identity, iam_policy};
use std::collections::BTreeMap;

fn denied(ctx: &Context, action: &str, resource: &str) -> Error {
    let mut error = Error::new(
        "AccessDenied",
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
pub(super) fn identity(ctx: &Context) -> Result<Option<&str>, Error> {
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
    .ok_or_else(|| denied(ctx, "sqs:*", "*"))?;
    Ok(Some(id))
}

#[cfg(feature = "discovery")]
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
        let saved: Option<String> = db.query_row("SELECT source FROM sqs_iam_sources WHERE account=?1 AND partition=?2 AND identity_id=?3",params![ctx.account,ctx.partition(),id],|r|r.get(0)).optional()?;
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
                db.execute("INSERT INTO sqs_iam_sources(account,partition,identity_id,source) VALUES(?1,?2,?3,?4)",params![ctx.account,ctx.partition(),id,source])?;
                source.to_owned()
            }
        }
    };
    let mut ctx = ctx.clone();
    if source == "iam" {
        // Evidence belongs only to this request; no policy documents are cached in SQS storage.
        let snapshot = iam_identity::remote(services, &ctx, id)
            .await
            .map_err(|_| denied(&ctx, "sqs:*", "*"))?;
        ctx.identity.as_mut().expect("caller")["_SqsPolicySnapshot"] = snapshot;
    }
    Ok(ctx)
}

pub(super) fn check(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<(), Error> {
    let mut caller = ctx.clone();
    let snapshot = if let Some(id) = identity(ctx)? {
        let remote: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM sqs_iam_sources WHERE account=?1 AND partition=?2 AND identity_id=?3 AND source='iam')",params![ctx.account,ctx.partition(),id],|r|r.get(0))?;
        let snapshot = if remote {
            ctx.identity.as_ref().and_then(|v| v.get("_SqsPolicySnapshot")).cloned()
                .ok_or_else(|| denied(ctx, &format!("sqs:{action}"), "*"))?
        } else { iam_identity::snapshot(db, ctx, id)? };
        if !snapshot["Entity"].is_object() { return Err(denied(ctx, &format!("sqs:{action}"), "*")); }
        snapshot
    } else {
        // Fake development credentials have root privileges, including resource-policy denies.
        if caller.identity.is_none() {
            caller.identity = Some(json!({"Arn":format!("arn:{}:iam::{}:root",ctx.partition(),ctx.account),"UserId":ctx.account}));
        }
        json!({"Entity":caller.identity,"Policies":[],"Boundary":null})
    };
    let ctx = &caller;
    let mut context = iam_policy::context(ctx, &snapshot["Entity"]);
    let mut keys = Vec::new();
    if let Some(tags) = input
        .get("tags")
        .or_else(|| input.get("Tags"))
        .and_then(Value::as_object)
    {
        for (key, value) in tags {
            context.insert(
                format!("aws:requesttag/{}", key.to_lowercase()),
                value.clone(),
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
    let resource = resource(db, ctx, action, input)?;
    let canonical = match action {
        "SendMessageBatch" => "SendMessage",
        "DeleteMessageBatch" => "DeleteMessage",
        "ChangeMessageVisibilityBatch" => "ChangeMessageVisibility",
        other => other,
    };
    let mut targets = vec![(canonical, resource.clone())];
    if action == "CreateQueue"
        && input
            .get("tags")
            .or_else(|| input.get("Tags"))
            .and_then(Value::as_object)
            .is_some_and(|v| !v.is_empty())
    {
        targets.push(("TagQueue", resource.clone()));
    }
    if matches!(
        action,
        "StartMessageMoveTask" | "CancelMessageMoveTask" | "ListMessageMoveTasks"
    ) {
        targets.push(("GetQueueAttributes", resource.clone()));
        if action != "ListMessageMoveTasks" {
            targets.push(("ReceiveMessage", resource.clone()));
            targets.push(("DeleteMessage", resource.clone()));
        }
        if action == "StartMessageMoveTask" {
            for destination in destinations(db, ctx, input)? {
                targets.push(("SendMessage", destination));
            }
        }
    }
    for (action, resource) in targets {
        let mut context = context.clone();
        context.insert(
            "aws:resourceaccount".into(),
            json!(resource.split(':').nth(4).unwrap_or(&ctx.account)),
        );
        if let Some((account, name)) = scoped(ctx, &resource) {
            let tags: Option<String> = db
                .query_row(
                    "SELECT tags FROM queues WHERE account=?1 AND region=?2 AND name=?3",
                    params![account, ctx.region, name],
                    |r| r.get(0),
                )
                .optional()?;
            if let Some(tags) = tags {
                for (key, value) in serde_json::from_str::<BTreeMap<String, Value>>(&tags)? {
                    context.insert(format!("aws:resourcetag/{}", key.to_lowercase()), value);
                }
            }
        }
        let operation = format!("sqs:{action}");
        let cross_account = scoped(ctx, &resource).is_some_and(|(account, _)| account != ctx.account);
        // These administrative operations cannot be delegated through a queue policy.
        if cross_account && !matches!(action, "SendMessage" | "ReceiveMessage" | "DeleteMessage"
            | "ChangeMessageVisibility" | "GetQueueUrl" | "GetQueueAttributes" | "ListDeadLetterSourceQueues" | "PurgeQueue") {
            return Err(denied(ctx, &operation, &resource));
        }
        let policy = if action == "CreateQueue" { Value::Null } else if let Some((account, name)) = scoped(ctx, &resource) {
            let raw: Option<String> = db.query_row("SELECT json_extract(attributes,'$.Policy') FROM queues WHERE account=?1 AND region=?2 AND name=?3", params![account,ctx.region,name], |r|r.get(0)).optional()?.flatten();
            match raw.filter(|v| !v.is_empty()) {
                // Older releases accepted malformed policies. Only the owning root can repair them.
                Some(raw) if action == "SetQueueAttributes" && input["Attributes"].get("Policy").is_some()
                    && !cross_account && ctx.identity.as_ref().and_then(|v| v["Arn"].as_str()).is_some_and(|v| v.ends_with(":root"))
                    && permissions::validate(&raw).is_err() => Value::Null,
                Some(raw) => serde_json::from_str(&raw)?,
                None => Value::Null,
            }
        } else { Value::Null };
        if (cross_account && !iam_policy::grants(&snapshot, ctx, &operation, &resource, &context, &Value::Null, false)?)
            || !iam_policy::grants(&snapshot, ctx, &operation, &resource, &context, &policy, cross_account)? {
            return Err(denied(ctx, &operation, &resource));
        }

    }
    Ok(())
}
fn scoped<'a>(ctx: &Context, arn: &'a str) -> Option<(&'a str, &'a str)> {
    let prefix = format!("arn:{}:sqs:{}:", ctx.partition(), ctx.region);
    let (account, name) = arn.strip_prefix(&prefix)?.split_once(':')?;
    (!name.is_empty()
        && !name.contains(':')
        && account.len() == 12
        && account.bytes().all(|b| b.is_ascii_digit()))
    .then_some((account, name))
}
fn resource(db: &Connection, ctx: &Context, action: &str, input: &Value) -> Result<String, Error> {
    match action {
        "ListQueues" => Ok("*".into()),
        "CreateQueue" | "GetQueueUrl" => {
            let account = if action=="GetQueueUrl" {input["QueueOwnerAWSAccountId"].as_str().unwrap_or(&ctx.account)} else {&ctx.account};
            Ok(format!("arn:{}:sqs:{}:{}:{}",ctx.partition(),ctx.region,account,required(input,"QueueName")?))
        }
        "StartMessageMoveTask" | "ListMessageMoveTasks" => Ok(required(input,"SourceArn")?.into()),
        "CancelMessageMoveTask" => db.query_row("SELECT json_extract(document,'$.SourceArn') FROM sqs_move_tasks WHERE handle=?1 AND account=?2 AND region=?3",params![required(input,"TaskHandle")?,ctx.account,ctx.region],|r|r.get(0)).optional()?.ok_or_else(||Error::new("ResourceNotFoundException","Message move task does not exist")),
        _ => {
            let url = required(input,"QueueUrl")?;
            let path = if url.starts_with('/') {url.to_owned()} else {
                url::Url::parse(url).map_err(|_|Error::new("InvalidAddress","Invalid queue URL"))?.path().to_owned()
            };
            let parts:Vec<_> = path.trim_matches('/').split('/').collect();
            if parts.len()!=2 { return Err(Error::new("InvalidAddress","Invalid queue URL")); }
            Ok(format!("arn:{}:sqs:{}:{}:{}",ctx.partition(),ctx.region,parts[0],parts[1]))
        }
    }
}
// Admission authorizes every explicit or currently known original destination.
// Persisting this set keeps a running move from gaining new destinations implicitly.
pub(super) fn destinations(
    db: &Connection,
    ctx: &Context,
    input: &Value,
) -> Result<Vec<String>, Error> {
    if let Some(arn) = input["DestinationArn"].as_str().filter(|v| !v.is_empty()) {
        return Ok(vec![arn.to_owned()]);
    }
    let source = required(input, "SourceArn")?;
    let mut statement=db.prepare("SELECT DISTINCT dead_letter_source FROM messages WHERE queue=(SELECT id FROM queues WHERE account=?1 AND region=?2 AND name=?3) AND dead_letter_source IS NOT NULL AND expires>?4 UNION SELECT 'arn:'||?5||':sqs:'||region||':'||account||':'||name FROM queues WHERE account=?1 AND region=?2 AND json_extract(NULLIF(json_extract(attributes,'$.RedrivePolicy'),''),'$.deadLetterTargetArn')=?6")?;
    let name = scoped(ctx, source).map(|(_, name)| name).unwrap_or("");
    Ok(statement
        .query_map(
            params![
                ctx.account,
                ctx.region,
                name,
                now(),
                ctx.partition(),
                source
            ],
            |r| r.get(0),
        )?
        .collect::<Result<Vec<_>, _>>()?)
}
pub(super) fn redrive_scope(
    db: &Connection,
    ctx: &Context,
    input: &Value,
) -> Result<Option<Vec<String>>, Error> {
    identity(ctx)?
        .map(|_| destinations(db, ctx, input))
        .transpose()
}

pub(super) fn internal(ctx: &Context) -> Result<(), Error> {
    if identity(ctx)?.is_some() {
        return Err(denied(ctx, "sqs:InternalServiceOperation", "*"));
    }
    Ok(())
}
