//! SNS uses current IAM grants, topic policies, and subscription ownership.
use super::*;
use crate::{iam_identity, iam_policy};

pub(super) fn denied() -> Error {
    let mut error = Error::new("AuthorizationError", "The caller is not authorized to access this SNS resource");
    error.status = axum::http::StatusCode::FORBIDDEN;
    error
}

pub(super) fn assume_error(mut error: Error) -> Error {
    if error.code == "AccessDenied" { error.code = "FailedToAssumeRole".into(); }
    error
}

#[cfg(feature = "discovery")]
pub(super) async fn resolve(store: &Store, ctx: &Context, services: Option<&crate::discovery::Discovery>) -> Result<Context, Error> {
    let mut ctx = ctx.clone();
    if let Some(snapshot) = iam_identity::resolve(store, &ctx, services, "sns_iam_sources")
        .await.map_err(|error| if error.code == "AccessDeniedException" { denied() } else { error })?
    {
        ctx.identity.as_mut().expect("caller")["_SnsPolicySnapshot"] = snapshot;
    }
    Ok(ctx)
}

pub(super) fn account<'a>(ctx: &Context, arn: &'a str) -> Result<&'a str, Error> {
    let prefix = format!("arn:{}:sns:{}:", ctx.partition(), ctx.region);
    let (account, name) = arn.strip_prefix(&prefix).and_then(|v| v.split_once(':')).ok_or_else(not_found)?;
    if account.len() != 12 || !account.bytes().all(|b| b.is_ascii_digit()) || name.is_empty() {
        return Err(not_found());
    }
    Ok(account)
}

pub(super) fn service(db: &Connection, ctx: &Context, input: &Value) -> Result<(), Error> {
    service_source(ctx, input)?;
    let service = required(input, "Service")?;
    let source = required(input, "SourceArn")?;
    let arn = required(input,"TopicArn")?;
    let topic = load_topic(db,ctx,arn)?;
    let principal = format!("{service}.amazonaws.com{}",if ctx.partition()=="aws-cn" {".cn"} else {""});
    let now = chrono::Utc::now();
    let mut conditions = BTreeMap::from([
        ("aws:sourcearn".into(),json!(source)),
        ("aws:sourceaccount".into(),json!(ctx.account)),
        ("aws:principalisawsservice".into(),json!(true)),
        ("aws:principalservicename".into(),json!(principal)),
        ("aws:requestedregion".into(),json!(ctx.region)),
        ("aws:resourceaccount".into(),topic["Owner"].clone()),
        ("aws:securetransport".into(),json!(true)),
        ("aws:currenttime".into(),json!(now.to_rfc3339())),
        ("aws:epochtime".into(),json!(now.timestamp())),
    ]);
    // CloudWatch and ElastiCache also support SNS's legacy SourceOwner key; S3 and EventBridge do not.
    if matches!(service,"cloudwatch"|"elasticache") { conditions.insert("aws:sourceowner".into(),json!(ctx.account)); }
    for (key,value) in topic["Tags"].as_object().into_iter().flatten() {
        conditions.insert(format!("aws:resourcetag/{}",key.to_lowercase()),value.clone());
    }
    let policy = topic["Attributes"]["Policy"].as_str().map(serde_json::from_str).transpose()?.unwrap_or(Value::Null);
    if !iam_policy::service_grants(&policy,&principal,"sns:Publish",arn,&conditions)? { return Err(denied()); }
    Ok(())
}

pub(super) fn service_source(ctx: &Context, input: &Value) -> Result<(), Error> {
    let service = required(input, "Service")?;
    let source = required(input, "SourceArn")?;
    let parts: Vec<_> = source.splitn(6, ':').collect();
    if parts.len()!=6 || parts[0]!="arn" || parts[1]!=ctx.partition() || parts[2]!=service
        || match service {
            "s3" => !parts[3].is_empty() || !parts[4].is_empty() || parts[5].is_empty() || parts[5].contains('/'),
            "cloudwatch" | "events" => parts[3]!=ctx.region || parts[4]!=ctx.account
                || !parts[5].strip_prefix(if service=="events" {"rule/"} else {"alarm:"}).is_some_and(|v|!v.is_empty()),
            "elasticache" => parts[3]!=ctx.region || parts[4]!=ctx.account
                || !parts[5].strip_prefix("cluster:").is_some_and(|v| !v.is_empty() && !v.contains(':')),
            "rds" => parts[3]!=ctx.region || parts[4]!=ctx.account
                || !parts[5].strip_prefix("es:").is_some_and(|v| !v.is_empty()),
            "scheduler" => parts[3]!=ctx.region || parts[4]!=ctx.account || !input["RoleArn"].is_string()
                || !parts[5].strip_prefix("schedule-group/").is_some_and(|v|!v.is_empty() && !v.contains('/')),
            _ => true,
        } || (input.get("RoleArn").is_some() && !matches!(service, "events" | "scheduler"))
    { return Err(invalid("Invalid SNS service source")); }
    Ok(())
}

pub(super) fn check(db: &Connection, ctx: &Context, action: &str, input: &Value) -> Result<(), Error> {
    let id = iam_identity::identity_id(ctx)?;
    // Confirmation tokens authenticate the endpoint independently of IAM credentials.
    if ctx.access_key.is_empty() && matches!(action, "ConfirmSubscription" | "Unsubscribe") {
        if action == "Unsubscribe" {
            let arn = required(input, "SubscriptionArn")?;
            let owner = confirmation::context(ctx, arn)?;
            match load_subscription(db, &owner, arn) {
                Ok(subscription) if confirmation::authenticated(db,&subscription)? => return Err(denied()),
                Err(error) if error.code != "NotFound" => return Err(error),
                _ => {}
            }
        }
        return Ok(());
    }
    let mut caller = ctx.clone();
    let snapshot = if let Some(id) = id {
        let remote: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM sns_iam_sources WHERE account=?1 AND partition=?2 AND identity_id=?3 AND source='iam')", params![ctx.account,ctx.partition(),id], |r| r.get(0))?;
        let snapshot = if remote {
            ctx.identity.as_ref().and_then(|v| v.get("_SnsPolicySnapshot")).cloned().ok_or_else(denied)?
        } else { iam_identity::snapshot(db, ctx, id).map_err(|_| denied())? };
        if !snapshot["Entity"].is_object() { return Err(denied()); }
        snapshot
    } else {
        if caller.identity.is_none() {
            caller.identity = Some(json!({"Arn":format!("arn:{}:iam::{}:root",ctx.partition(),ctx.account),"UserId":ctx.account}));
        }
        json!({"Entity":caller.identity,"Policies":[],"Boundary":null})
    };
    let ctx = &caller;
    let subscription = matches!(action, "GetSubscriptionAttributes" | "SetSubscriptionAttributes" | "Unsubscribe");
    let arn = match action {
        action if sms::handles(action) => "*".to_owned(),
        "ListTopics" | "ListSubscriptions" | "ListPlatformApplications" => "*".to_owned(),
        "CreatePlatformApplication" => format!("arn:{}:sns:{}:{}:app/{}/{}",ctx.partition(),ctx.region,ctx.account,required(input,"Platform")?,required(input,"Name")?),
        "CreatePlatformEndpoint" | "GetPlatformApplicationAttributes" | "SetPlatformApplicationAttributes" | "DeletePlatformApplication" | "ListEndpointsByPlatformApplication" => required(input,"PlatformApplicationArn")?.into(),
        "GetEndpointAttributes" | "SetEndpointAttributes" | "DeleteEndpoint" => required(input,"EndpointArn")?.into(),
        "Publish" if input.get("TargetArn").is_some() => required(input,"TargetArn")?.into(),
        "CreateTopic" => format!("arn:{}:sns:{}:{}:{}",ctx.partition(),ctx.region,ctx.account,required(input,"Name")?),
        "TagResource" | "UntagResource" | "ListTagsForResource" | "GetDataProtectionPolicy" | "PutDataProtectionPolicy" => required(input,"ResourceArn")?.into(),
        _ if subscription => required(input,"SubscriptionArn")?.rsplit_once(':').ok_or_else(not_found)?.0.into(),
        _ => required(input,"TopicArn")?.into(),
    };
    let topic = if arn == "*" { Value::Null } else {
        account(ctx, &arn)?;
        match load_topic(db, ctx, &arn) {
            Ok(value) => value,
            Err(error) if error.code == "NotFound" => Value::Null,
            Err(error) => return Err(error),
        }
    };
    if subscription {
        match load_subscription(db, ctx, required(input,"SubscriptionArn")?) {
            Ok(value) => {
                let owner = value["Owner"] == ctx.account;
                let topic_owner = topic["Owner"] == ctx.account;
                if !owner && !(topic_owner && matches!(action, "Unsubscribe" | "GetSubscriptionAttributes"))
                    && !(action == "Unsubscribe" && !confirmation::authenticated(db,&value)?) {
                    return Err(denied());
                }
            }
            Err(error) if action == "Unsubscribe" && error.code == "NotFound" => {},
            Err(error) => return Err(error),
        }
    }
    let mut conditions = iam_policy::context(ctx, &snapshot["Entity"]);
    conditions.insert("aws:resourceaccount".into(), json!(arn.split(':').nth(4).unwrap_or(&ctx.account)));
    for (key,value) in topic["Tags"].as_object().into_iter().flatten() {
        conditions.insert(format!("aws:resourcetag/{}",key.to_lowercase()),value.clone());
    }
    let tags = tags(input)?;
    let mut keys = Vec::new();
    for (key,value) in &tags {
        conditions.insert(format!("aws:requesttag/{}",key.to_lowercase()),json!(value));
        keys.push(json!(key));
    }
    keys.extend(list(input,"TagKeys.member.")?.into_iter().map(Value::String));
    if !keys.is_empty() { conditions.insert("aws:tagkeys".into(),json!(keys)); }
    if action == "Subscribe" {
        conditions.insert("sns:protocol".into(),input["Protocol"].clone());
        conditions.insert("sns:endpoint".into(),input["Endpoint"].clone());
        let existing: Option<String> = db.query_row("SELECT document FROM sns_subscriptions WHERE topic=?1 AND json_extract(document,'$.Protocol')=?2 AND json_extract(document,'$.Endpoint')=?3",params![arn,required(input,"Protocol")?,required(input,"Endpoint")?],|r|r.get(0)).optional()?;
        if let Some(existing) = existing {
            let existing: Value = serde_json::from_str(&existing)?;
            if existing["Owner"] != ctx.account && !map(input,"Attributes.entry.","key","value")?.is_empty() {
                return Err(denied());
            }
        }
    }
    let canonical = if action == "PublishBatch" { "Publish" } else { action };
    let cross = arn != "*" && account(ctx,&arn)? != ctx.account;
    let resource_policy = !subscription && !matches!(action,"CreateTopic" | "ConfirmSubscription");
    if cross && resource_policy && !matches!(canonical,"Publish" | "Subscribe" | "GetTopicAttributes" | "ListSubscriptionsByTopic") {
        return Err(denied());
    }
    let policy = if resource_policy {
        match topic["Attributes"]["Policy"].as_str() {
            // Old stores may contain malformed policies; only the owning root can repair them.
            Some(raw) if action == "SetTopicAttributes" && input["AttributeName"] == "Policy"
                && !cross && ctx.identity.as_ref().and_then(|v| v["Arn"].as_str()).is_some_and(|v| v.ends_with(":root"))
                && policy::validate(raw,&arn).is_err() => Value::Null,
            Some(raw) => serde_json::from_str(raw)?,
            None => Value::Null,
        }
    } else { Value::Null };
    let operation = format!("sns:{canonical}");
    if !iam_policy::grants(&snapshot,ctx,&operation,&arn,&conditions,&policy,cross && resource_policy)?
        || (cross && resource_policy && !iam_policy::grants(&snapshot,ctx,&operation,&arn,&conditions,&Value::Null,false)?) {
        return Err(denied());
    }
    if action == "CreateTopic" && !tags.is_empty()
        && !iam_policy::grants(&snapshot,ctx,"sns:TagResource",&arn,&conditions,&Value::Null,false)? {
        return Err(denied());
    }
    let mut attributes = map(input,"Attributes.entry.","key","value")?;
    if matches!(action,"SetTopicAttributes" | "SetSubscriptionAttributes") {
        attributes.insert(required(input,"AttributeName")?.into(),input["AttributeValue"].as_str().unwrap_or_default().into());
    }
    for (name,role) in attributes {
        if role.is_empty() || !(name == "SubscriptionRoleArn" || name.ends_with("FeedbackRoleArn")) { continue; }
        let prefix = format!("arn:{}:iam::{}:role/",ctx.partition(),ctx.account);
        if !role.strip_prefix(&prefix).is_some_and(|p| !p.is_empty()) { return Err(denied()); }
        let mut conditions = conditions.clone();
        conditions.insert("iam:passedtoservice".into(),json!("sns.amazonaws.com"));
        conditions.insert("iam:associatedresourcearn".into(),json!(arn));
        if !iam_policy::grants(&snapshot,ctx,"iam:PassRole",&role,&conditions,&Value::Null,false)? { return Err(denied()); }
    }
    Ok(())
}
