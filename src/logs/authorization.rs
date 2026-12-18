//! Current identity grants for Logs APIs, including independently owned IAM policies.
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
    error.status = axum::http::StatusCode::BAD_REQUEST;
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
    .ok_or_else(|| denied(ctx, "logs:*", "*"))?;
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
        let saved: Option<String> = db.query_row("SELECT source FROM logs_iam_sources WHERE account=?1 AND partition=?2 AND identity_id=?3",params![ctx.account,ctx.partition(),id],|r|r.get(0)).optional()?;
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
                db.execute("INSERT INTO logs_iam_sources(account,partition,identity_id,source) VALUES(?1,?2,?3,?4)",params![ctx.account,ctx.partition(),id,source])?;
                source.to_owned()
            }
        }
    };
    let mut ctx = ctx.clone();
    if source == "iam" {
        // Evidence belongs only to this request; no policy documents are cached in Logs storage.
        let snapshot = iam_identity::remote(services, &ctx, id)
            .await
            .map_err(|_| denied(&ctx, "logs:*", "*"))?;
        ctx.identity.as_mut().expect("caller")["_LogsPolicySnapshot"] = snapshot;
    }
    Ok(ctx)
}

fn snapshot(db: &Connection, ctx: &Context, id: &str, action: &str) -> Result<Value, Error> {
    let remote: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM logs_iam_sources WHERE account=?1 AND partition=?2 AND identity_id=?3 AND source='iam')",params![ctx.account,ctx.partition(),id],|r|r.get(0))?;
    let snapshot = if remote {
        ctx.identity
            .as_ref()
            .and_then(|v| v.get("_LogsPolicySnapshot"))
            .cloned()
            .ok_or_else(|| denied(ctx, &format!("logs:{action}"), "*"))?
    } else {
        iam_identity::snapshot(db, ctx, id)?
    };
    if !snapshot["Entity"].is_object() {
        return Err(denied(ctx, &format!("logs:{action}"), "*"));
    }
    Ok(snapshot)
}

pub(super) fn destination_write(db: &Connection, ctx: &Context, action: &str, resource: &str, owner: &str, policy: &Value) -> Result<(), Error> {
    let cross_account = owner != ctx.account;
    let Some(id) = identity(ctx)? else {
        return if cross_account { Err(denied(ctx, action, resource)) } else { Ok(()) };
    };
    let snapshot = snapshot(db, ctx, id, action)?;
    let mut context = iam_policy::context(ctx, &snapshot["Entity"]);
    context.insert("aws:resourceaccount".into(), json!(owner));
    if cross_account && !iam_policy::grants(&snapshot, ctx, action, resource, &context, &Value::Null, false)? {
        return Err(denied(ctx, action, resource));
    }
    if !iam_policy::grants(&snapshot, ctx, action, resource, &context, policy, cross_account)? {
        return Err(denied(ctx, action, resource));
    }
    Ok(())
}

pub(super) fn allows_delivery(db: &Connection, ctx: &Context, owner: &str, arn: &str, policy: &Value) -> Result<bool, Error> {
    let mut caller = ctx.clone();
    let snapshot = if let Some(id) = identity(ctx)? {
        snapshot(db, ctx, id, "CreateDelivery")?
    } else {
        caller.identity = Some(json!({"Arn":format!("arn:{}:iam::{}:root", ctx.partition(), ctx.account), "UserId":ctx.account}));
        json!({"Entity":caller.identity,"Policies":[],"Boundary":null})
    };
    let mut context = iam_policy::context(&caller, &snapshot["Entity"]);
    context.insert("aws:resourceaccount".into(), json!(owner));
    iam_policy::grants(&snapshot, &caller, "logs:CreateDelivery", arn, &context, policy, true)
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
    let snapshot = snapshot(db, ctx, id, action)?;
    let mut context = iam_policy::context(ctx, &snapshot["Entity"]);
    let mut tag_keys = Vec::new();
    if let Some(tags) = input["tags"].as_object() {
        for (key, value) in tags {
            context.insert(
                format!("aws:requesttag/{}", key.to_lowercase()),
                value.clone(),
            );
            tag_keys.push(json!(key));
        }
    }
    for field in ["tagKeys", "tags"] {
        if let Some(keys) = input[field].as_array() {
            tag_keys.extend(keys.iter().cloned());
        }
    }
    if !tag_keys.is_empty() {
        context.insert("aws:tagkeys".into(), json!(tag_keys));
    }
    if action == "PutDeliverySource" && input["resourceArn"].is_string() {
        context.insert("logs:loggeneratingresourcearns".into(), json!([input["resourceArn"]]));
    }
    if action == "PutDeliveryDestination" && input["deliveryDestinationConfiguration"]["destinationResourceArn"].is_string() {
        context.insert("logs:deliverydestinationresourcearn".into(), input["deliveryDestinationConfiguration"]["destinationResourceArn"].clone());
    }
    if action == "PutSubscriptionFilter" && input["destinationArn"].is_string() {
        context.insert("logs:destinationarn".into(), input["destinationArn"].clone());
    }
    let account_subscription = if action == "PutAccountPolicy" && input["policyType"] == "SUBSCRIPTION_FILTER_POLICY" {
        input["policyDocument"].as_str().and_then(|v|serde_json::from_str::<Value>(v).ok())
            .filter(|v|v["DestinationArn"].is_string())
    } else { None };
    if let Some(document) = &account_subscription {
        context.insert("logs:destinationarn".into(), document["DestinationArn"].clone());
    }
    let mut unmask = input["unmask"] == true;
    for (resource, group_name) in targets(db, ctx, action, input, &mut unmask)? {
        let mut context = context.clone();
        context.insert("aws:resourceaccount".into(), json!(ctx.account));
        if let Some(name) = &group_name {
            let tags: Option<String> = db
                .query_row(
                    "SELECT tags FROM logs_groups WHERE account=?1 AND region=?2 AND name=?3",
                    params![ctx.account, ctx.region, name],
                    |r| r.get(0),
                )
                .optional()?;
            if let Some(tags) = tags {
                for (key, value) in serde_json::from_str::<BTreeMap<String, Value>>(&tags)? {
                    context.insert(format!("aws:resourcetag/{}", key.to_lowercase()), value);
                }
            }
        }
        if delivery::is_resource(&resource) {
            for (key, value) in delivery::tags(db, ctx, &resource)?.as_object().expect("tags") {
                context.insert(format!("aws:resourcetag/{}", key.to_lowercase()), value.clone());
            }
        }
        if destinations::is_resource(&resource) {
            if let Some(account) = resource.split(':').nth(4) {
                context.insert("aws:resourceaccount".into(), json!(account));
            }
            for (key, value) in destinations::tags(db, ctx, &resource)?.as_object().expect("tags") {
                context.insert(format!("aws:resourcetag/{}", key.to_lowercase()), value.clone());
            }
        }
        let operation = format!("logs:{action}");
        if !iam_policy::grants(&snapshot, ctx, &operation, &resource, &context, &Value::Null, false)? {
            return Err(denied(ctx, &operation, &resource));
        }
        // Account policy administration also requires the corresponding per-type permission.
        let dependency = match (action, input["policyType"].as_str().unwrap_or("")) {
            ("PutAccountPolicy", "DATA_PROTECTION_POLICY") => Some("logs:PutDataProtectionPolicy"),
            ("DescribeAccountPolicies", "DATA_PROTECTION_POLICY") => Some("logs:GetDataProtectionPolicy"),
            ("DeleteAccountPolicy", "DATA_PROTECTION_POLICY") => Some("logs:DeleteDataProtectionPolicy"),
            ("PutAccountPolicy", "SUBSCRIPTION_FILTER_POLICY") => Some("logs:PutSubscriptionFilter"),
            ("DescribeAccountPolicies", "SUBSCRIPTION_FILTER_POLICY") => Some("logs:DescribeSubscriptionFilters"),
            ("DeleteAccountPolicy", "SUBSCRIPTION_FILTER_POLICY") => Some("logs:DeleteSubscriptionFilter"),
            ("PutAccountPolicy", "TRANSFORMER_POLICY") => Some("logs:PutTransformer"),
            ("DescribeAccountPolicies", "TRANSFORMER_POLICY") => Some("logs:GetTransformer"),
            ("DeleteAccountPolicy", "TRANSFORMER_POLICY") => Some("logs:DeleteTransformer"),
            ("PutAccountPolicy", "FIELD_INDEX_POLICY") => Some("logs:PutIndexPolicy"),
            ("DescribeAccountPolicies", "FIELD_INDEX_POLICY") => Some("logs:DescribeIndexPolicies"),
            ("DeleteAccountPolicy", "FIELD_INDEX_POLICY") => Some("logs:DeleteIndexPolicy"),
            _ => None,
        };
        if let Some(dependency) = dependency {
            if !iam_policy::grants(&snapshot, ctx, dependency, "*", &context, &Value::Null, false)? {
                return Err(denied(ctx, dependency, "*"));
            }
        }
        if let Some(destination) = account_subscription.as_ref().and_then(|v|v["DestinationArn"].as_str()).filter(|v|destinations::is_resource(v)) {
            let mut destination_context = context.clone();
            if let Some(account) = destination.split(':').nth(4) {
                destination_context.insert("aws:resourceaccount".into(), json!(account));
            }
            for (key, value) in destinations::tags(db, ctx, destination)?.as_object().expect("tags") {
                destination_context.insert(format!("aws:resourcetag/{}", key.to_lowercase()), value.clone());
            }
            if !iam_policy::grants(&snapshot, ctx, "logs:PutSubscriptionFilter", destination, &destination_context, &Value::Null, false)? {
                return Err(denied(ctx, "logs:PutSubscriptionFilter", destination));
            }
        }
        if action == "CreateLogGroup" && input["tags"].as_object().is_some_and(|v| !v.is_empty()) {
            let bare = resource.strip_suffix(":*").unwrap_or(&resource);
            if !iam_policy::grants(&snapshot, ctx, "logs:TagResource", bare, &context, &Value::Null, false)?
                && !iam_policy::grants(&snapshot, ctx, "logs:TagLogGroup", &resource, &context, &Value::Null, false)?
            {
                return Err(denied(ctx, "logs:TagResource", bare));
            }
        }
        if matches!(action, "PutDeliverySource" | "PutDeliveryDestination" | "CreateDelivery" | "PutDestination")
            && input["tags"].as_object().is_some_and(|v| !v.is_empty())
            && (action != "CreateDelivery" || resource == delivery::arn(ctx, "delivery", "*"))
            && !iam_policy::grants(&snapshot, ctx, "logs:TagResource", &resource, &context, &Value::Null, false)?
        {
            return Err(denied(ctx, "logs:TagResource", &resource));
        }
        if unmask {
            let group_resource = group_name
                .as_ref()
                .map(|name| format!("{}:*", arn(ctx, name)))
                .unwrap_or_else(|| resource.clone());
            if !iam_policy::grants(&snapshot, ctx, "logs:Unmask", &group_resource, &context, &Value::Null, false)? {
                return Err(denied(ctx, "logs:Unmask", &group_resource));
            }
        }
        if matches!(action, "PutSubscriptionFilter" | "PutDestination") || account_subscription.is_some() {
            let role = account_subscription.as_ref().and_then(|v|v["RoleArn"].as_str()).or_else(||input["roleArn"].as_str());
            if let Some(role) = role {
                context.retain(|key, _| !key.starts_with("aws:resourcetag/"));
                context.insert(
                    "iam:passedtoservice".into(),
                    json!(format!(
                        "logs.{}",
                        if ctx.partition() == "aws-cn" {
                            "amazonaws.com.cn"
                        } else {
                            "amazonaws.com"
                        }
                    )),
                );
                context.insert("iam:associatedresourcearn".into(), json!(resource));
                if !iam_policy::grants(&snapshot, ctx, "iam:PassRole", role, &context, &Value::Null, false)? {
                    return Err(denied(ctx, "iam:PassRole", role));
                }
            }
        }
    }
    Ok(())
}
fn targets(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
    unmask: &mut bool,
) -> Result<Vec<(String, Option<String>)>, Error> {
    if let Some(resources) = destinations::targets(ctx, action, input) {
        return Ok(resources.into_iter().map(|resource| (resource, None)).collect());
    }
    if let Some(resources) = delivery::targets(db, ctx, action, input)? {
        return Ok(resources.into_iter().map(|resource| (resource, None)).collect());
    }
    let names = match action {
        "DescribeLogGroups"
        | "ListLogGroups"
        | "DescribeQueries"
        | "ListLogGroupsForQuery"
        | "StopQuery"
        | "TestMetricFilter"
        | "PutAccountPolicy"
        | "DescribeAccountPolicies"
        | "DeleteAccountPolicy"
        | "PutResourcePolicy"
        | "DescribeResourcePolicies"
        | "DeleteResourcePolicy"
        | "PutQueryDefinition"
        | "DescribeQueryDefinitions"
        | "DeleteQueryDefinition" => return Ok(vec![("*".into(), None)]),
        "StartQuery" => {
            let dynamic = insights::source_groups(db,ctx,input["queryString"].as_str().unwrap_or_default())?;
            let mut names = dynamic.as_ref().map(|(groups,_)|groups.iter().map(|(_,name)|name.clone()).collect::<Vec<_>>()).unwrap_or_default();
            if let Some(name) = input["logGroupName"].as_str() {
                names.push(name.to_owned());
            }
            for field in ["logGroupNames", "logGroupIdentifiers"] {
                if let Some(values) = input[field].as_array() {
                    for value in values {
                        let name = value.as_str().ok_or_else(|| invalid("Invalid log group selector"))?;
                        let name = if field == "logGroupIdentifiers" {
                            insights::group_identifier(name)
                        } else {
                            name
                        };
                        names.push(name.to_owned());
                    }
                }
            }
            if names.is_empty() {
                if dynamic.is_some() { return Ok(vec![("*".into(),None)]); }
                return Err(invalid("Log groups are required"));
            }
            names
        }
        "GetQueryResults" => {
            let raw: Option<String> = db
                .query_row(
                    "SELECT request FROM logs_queries WHERE id=?1 AND account=?2 AND region=?3",
                    params![required(input, "queryId")?, ctx.account, ctx.region],
                    |r| r.get(0),
                )
                .optional()?;
            let value: Value = serde_json::from_str(&raw.ok_or_else(not_found)?)?;
            *unmask |= value["unmask"] == true;
            value["logGroupNames"]
                .as_array()
                .ok_or_else(|| Error::internal("Invalid query groups"))?
                .iter()
                .map(|v| {
                    v.as_str()
                        .map(str::to_owned)
                        .ok_or_else(|| Error::internal("Invalid query group"))
                })
                .collect::<Result<Vec<_>, _>>()?
        }
        "GetLogRecord" => vec![insights::select_record(db, ctx, input)?.0.group],
        "GetDataProtectionPolicy" | "PutDataProtectionPolicy" | "DeleteDataProtectionPolicy" => match data_protection_identifier(input) {
            Some(name) if !name.is_empty() => vec![name],
            _ => return Ok(vec![("*".into(), None)]),
        },
        "DescribeMetricFilters" if input.get("logGroupName").is_none() => {
            return Ok(vec![("*".into(), None)]);
        }
        "CreateLogGroup"
        | "DeleteLogGroup"
        | "CreateLogStream"
        | "DeleteLogStream"
        | "GetLogEvents"
        | "GetLogGroupFields"
        | "PutLogEvents"
        | "GetLogObject"
        | "DescribeLogStreams"
        | "FilterLogEvents"
        | "PutRetentionPolicy"
        | "DeleteRetentionPolicy"
        | "PutLogGroupDeletionProtection"
        | "AssociateKmsKey"
        | "DisassociateKmsKey"
        | "PutMetricFilter"
        | "DescribeMetricFilters"
        | "DeleteMetricFilter"
        | "PutSubscriptionFilter"
        | "DescribeSubscriptionFilters"
        | "DeleteSubscriptionFilter"
        | "TagResource"
        | "UntagResource"
        | "ListTagsForResource"
        | "TagLogGroup"
        | "UntagLogGroup"
        | "ListTagsLogGroup" => {
            let name = [
                "logGroupName",
                "logGroupIdentifier",
                "resourceArn",
                "resourceIdentifier",
            ]
            .iter()
            .find_map(|k| input[*k].as_str())
            .ok_or_else(|| invalid("Log group is required"))?;
            vec![name.to_owned()]
        }
        _ => return Err(Error::unsupported(action)),
    };
    let mut targets = Vec::new();
    for name in names {
        let prefix = arn(ctx, "");
        let name = if name.starts_with("arn:") {
            name.strip_prefix(&prefix)
                .ok_or_else(group_not_found)?
                .strip_suffix(":*")
                .unwrap_or_else(|| name.strip_prefix(&prefix).expect("prefix"))
                .to_owned()
        } else {
            name
        };
        valid_group(&name).map_err(|error| {
            if action == "StartQuery" { group_not_found() } else { error }
        })?;
        let base = arn(ctx, &name);
        let resource = if matches!(
            action,
            "CreateLogStream" | "DeleteLogStream" | "GetLogEvents" | "PutLogEvents"
        ) {
            format!("{base}:log-stream:{}", required(input, "logStreamName")?)
        } else if matches!(
            action,
            "TagResource" | "UntagResource" | "ListTagsForResource"
        ) {
            base
        } else {
            format!("{base}:*")
        };
        targets.push((resource, Some(name)));
    }
    if action == "PutSubscriptionFilter" && input["destinationArn"].as_str().is_some_and(destinations::is_resource) {
        targets.push((input["destinationArn"].as_str().expect("ARN").into(), None));
    }
    Ok(targets)
}
