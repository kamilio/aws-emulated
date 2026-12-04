//! Evaluate IAM identity grants against the resources the operation actually addresses.
use super::*;
use crate::iam_policy::evaluate;
use std::sync::OnceLock;

fn resources() -> &'static BTreeMap<String, Vec<String>> {
    static RESOURCES: OnceLock<BTreeMap<String, Vec<String>>> = OnceLock::new();
    RESOURCES.get_or_init(|| {
        serde_json::from_str(include_str!("action-resources.json"))
            .expect("bundled IAM action resources")
    })
}

fn denied(ctx: &Context, action: &str, resource: &str, reason: &str) -> Error {
    iam_error(
        "AccessDenied",
        format!(
            "User: {} is not authorized to perform: iam:{action} on resource: {resource} {reason}",
            ctx.identity
                .as_ref()
                .and_then(|v| v["Arn"].as_str())
                .unwrap_or("unknown")
        ),
        StatusCode::FORBIDDEN,
    )
}

pub(super) fn check(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<(), Error> {
    let Some(identity) = &ctx.identity else {
        // Development bootstrap credentials retain their account-root behavior.
        if ctx.access_key.starts_with("AKIA") || ctx.access_key.starts_with("ASIA") {
            return Err(iam_error(
                "InvalidClientTokenId",
                "The security token included in the request is invalid",
                StatusCode::FORBIDDEN,
            ));
        }
        return Ok(());
    };
    if identity["Arn"]
        .as_str()
        .is_some_and(|arn| arn.ends_with(":root"))
    {
        return Ok(());
    }
    let id = identity["UserId"]
        .as_str()
        .ok_or_else(|| denied(ctx, action, "*", "because the caller identity is missing"))?
        .split(':')
        .next()
        .expect("identity ID");
    let snapshot = crate::lambda_url_identity::snapshot(db, ctx, id)?;
    let entity = &snapshot["Entity"];
    if !entity.is_object() {
        return Err(denied(
            ctx,
            action,
            "*",
            "because the IAM identity no longer exists",
        ));
    }
    let now = chrono::Utc::now();
    let mut context = BTreeMap::from([
        ("aws:principalarn".into(), entity["Arn"].clone()),
        ("aws:principalaccount".into(), json!(ctx.account)),
        ("aws:userid".into(), identity["UserId"].clone()),
        (
            "aws:principaltype".into(),
            json!(if entity.get("RoleId").is_some() {
                "AssumedRole"
            } else {
                "User"
            }),
        ),
        ("aws:requestedregion".into(), json!(ctx.region)),
        (
            "aws:securetransport".into(),
            json!(ctx.endpoint.starts_with("https://")),
        ),
        ("aws:currenttime".into(), json!(now.to_rfc3339())),
        ("aws:epochtime".into(), json!(now.timestamp())),
    ]);
    if let Some(name) = entity.get("UserName") {
        context.insert("aws:username".into(), name.clone());
    }
    if identity["SessionType"] == "Role" {
        context.insert("aws:multifactorauthpresent".into(), json!(false));
    }
    if let Some(source) = identity.get("SourceIdentity") {
        context.insert("aws:sourceidentity".into(), source.clone());
    }
    for tag in entity["Tags"].as_array().into_iter().flatten() {
        if let Some(key) = tag["Key"].as_str() {
            context.insert(
                format!("aws:principaltag/{}", key.to_lowercase()),
                tag["Value"].clone(),
            );
        }
    }
    if let Some(tags) = identity["PrincipalTags"].as_object() {
        for (key, value) in tags {
            context.insert(
                format!("aws:principaltag/{}", key.to_lowercase()),
                value.clone(),
            );
        }
    }
    #[cfg(feature = "discovery")]
    crate::request_metadata::policy_context(&mut context);
    let requested_tags = tags(input)?;
    let mut tag_keys = Vec::new();
    for tag in requested_tags.as_array().expect("tags") {
        let key = required(tag, "Key")?;
        tag_keys.push(json!(key));
        context.insert(
            format!("aws:requesttag/{}", key.to_lowercase()),
            tag["Value"].clone(),
        );
    }
    tag_keys.extend(members(input, "TagKeys.member.")?);
    if !tag_keys.is_empty() {
        context.insert("aws:tagkeys".into(), json!(tag_keys));
    }
    for (parameter, condition) in [
        ("PermissionsBoundary", "iam:permissionsboundary"),
        ("PolicyArn", "iam:policyarn"),
        ("AWSServiceName", "iam:awsservicename"),
    ] {
        if let Some(value) = input.get(parameter) {
            context.insert(condition.into(), value.clone());
        }
    }
    let types = resources()
        .get(action)
        .ok_or_else(|| Error::unsupported(action))?;
    let targets = if types.is_empty() {
        vec![("*".into(), Value::Null)]
    } else {
        types
            .iter()
            .map(|kind| target(db, ctx, action, input, kind))
            .collect::<Result<Vec<_>, _>>()?
    };
    let tag_action = if !requested_tags.as_array().expect("tags").is_empty() {
        match action {
            "CreateUser" => Some("TagUser"),
            "CreateRole" => Some("TagRole"),
            "CreatePolicy" => Some("TagPolicy"),
            "CreateInstanceProfile" => Some("TagInstanceProfile"),
            "CreateOpenIDConnectProvider" => Some("TagOpenIDConnectProvider"),
            "UploadServerCertificate" => Some("TagServerCertificate"),
            _ => None,
        }
    } else {
        None
    };
    for (resource, tags) in targets {
        let mut context = context.clone();
        context.insert(
            "aws:resourceaccount".into(),
            json!(resource.split(':').nth(4).unwrap_or(&ctx.account)),
        );
        for tag in tags.as_array().into_iter().flatten() {
            if let Some(key) = tag["Key"].as_str() {
                context.insert(
                    format!("aws:resourcetag/{}", key.to_lowercase()),
                    tag["Value"].clone(),
                );
            }
        }
        for action in std::iter::once(action).chain(tag_action) {
            let operation = format!("iam:{action}");
            let mut allowed = false;
            for policy in snapshot["Policies"].as_array().expect("policy snapshot") {
                let (allow, deny) = evaluate(policy, &operation, &resource, &context)?;
                if deny {
                    return Err(denied(
                        ctx,
                        action,
                        &resource,
                        "with an explicit deny in an identity-based policy",
                    ));
                }
                allowed |= allow;
            }
            if !allowed {
                return Err(denied(
                    ctx,
                    action,
                    &resource,
                    "because no identity-based policy allows the action",
                ));
            }
            if !snapshot["Boundary"].is_null() {
                let (allow, deny) =
                    evaluate(&snapshot["Boundary"], &operation, &resource, &context)?;
                if deny || !allow {
                    return Err(denied(
                        ctx,
                        action,
                        &resource,
                        "because the permissions boundary does not allow the action",
                    ));
                }
            }
        }
    }
    Ok(())
}

fn target(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
    kind: &str,
) -> Result<(String, Value), Error> {
    let prefix = format!("arn:{}:iam::{}:", ctx.partition(), ctx.account);
    if kind == "oidc-provider" {
        if action == "CreateOpenIDConnectProvider" {
            return Ok((
                format!(
                    "{prefix}oidc-provider/{}",
                    oidc::issuer(required(input, "Url")?)?
                ),
                Value::Null,
            ));
        }
        let arn = required(input, "OpenIDConnectProviderArn")?;
        let tags = oidc::find(db, ctx, arn)?
            .map(|v| v["Tags"].clone())
            .unwrap_or(Value::Null);
        return Ok((arn.into(), tags));
    }
    if action == "CreateServiceLinkedRole" {
        let service = required(input, "AWSServiceName")?;
        let (base, _) = service_linked::service(service)?;
        let name = string(input, "CustomSuffix")
            .map_or_else(|| base.to_owned(), |suffix| format!("{base}_{suffix}"));
        return Ok((
            format!("{prefix}role/aws-service-role/{service}/{name}"),
            Value::Null,
        ));
    }
    if action == "GetServiceLinkedRoleDeletionStatus" {
        let task = find(
            db,
            ctx,
            "ServiceLinkedRoleDeletion",
            required(input, "DeletionTaskId")?,
        )?;
        if let Some(name) = task.as_ref().and_then(|v| v["RoleName"].as_str()) {
            if let Some(role) = find(db, ctx, "Role", name)? {
                return Ok((required(&role, "Arn")?.into(), role["Tags"].clone()));
            }
            // The task ID retains the deleted role's service path and name.
            if let Some((path, _)) = required(input, "DeletionTaskId")?
                .strip_prefix("task/")
                .and_then(|v| v.rsplit_once('/'))
            {
                return Ok((format!("{prefix}role/{path}"), Value::Null));
            }
        }
        return Ok(("*".into(), Value::Null));
    }
    if action == "GetAccessKeyLastUsed" {
        let record: Option<String> = db.query_row("SELECT document FROM local_credentials WHERE id=?1 AND json_extract(document,'$.Account')=?2 AND json_extract(document,'$.Partition')=?3",params![required(input,"AccessKeyId")?,ctx.account,ctx.partition()],|r|r.get(0)).optional()?;
        if let Some(record) = record {
            let record: Value = serde_json::from_str(&record)?;
            let user = crate::lambda_url_identity::snapshot(db, ctx, required(&record, "UserId")?)?;
            return Ok((
                required(&record, "Arn")?.into(),
                user["Entity"]["Tags"].clone(),
            ));
        }
        return Ok(("*".into(), Value::Null));
    }
    if kind == "policy" && action != "CreatePolicy" {
        let arn = required(input, "PolicyArn")?;
        let raw:Option<String>=db.query_row("SELECT document FROM iam_resources WHERE account=?1 AND partition=?2 AND kind='Policy' AND json_extract(document,'$.Arn')=?3",params![ctx.account,ctx.partition(),arn],|r|r.get(0)).optional()?;
        let tags = raw
            .map(|s| serde_json::from_str::<Value>(&s))
            .transpose()?
            .map(|v| v["Tags"].clone())
            .unwrap_or(Value::Null);
        return Ok((arn.into(), tags));
    }
    let entity_kind = match kind {
        "user" => "User",
        "role" => "Role",
        "group" => "Group",
        "instance-profile" => "InstanceProfile",
        "server-certificate" => "ServerCertificate",
        "policy" => "Policy",
        _ => {
            return Err(Error::unsupported(
                "IAM resource authorization for this operation",
            ));
        }
    };
    let name = entity_name(ctx, input, entity_kind)?;
    let creating = action == format!("Create{entity_kind}") || action == "UploadServerCertificate";
    if !creating {
        if let Some(entity) = find(db, ctx, entity_kind, &name)? {
            let arn = if entity_kind == "ServerCertificate" {
                required(&entity["ServerCertificateMetadata"], "Arn")?
            } else {
                required(&entity, "Arn")?
            };
            return Ok((arn.into(), entity["Tags"].clone()));
        }
    }
    let path = if creating {
        string(input, "Path").unwrap_or("/")
    } else {
        "/"
    };
    Ok((format!("{prefix}{kind}{path}{name}"), Value::Null))
}
