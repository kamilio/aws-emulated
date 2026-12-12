use super::*;
use crate::iam_policy::{applies, evaluate, statements, strings};
use std::net::IpAddr;

#[allow(clippy::too_many_arguments)]
pub(super) fn authorize(
    db: &Connection,
    target: &Context,
    name: &str,
    qualifier: &str,
    auth_type: &str,
    caller: Option<&(Context, Value)>,
    source_ip: IpAddr,
) -> Result<(), Error> {
    if auth_type == "AWS_IAM" && caller.is_none() {
        return Err(http::forbidden());
    }
    let resource = function_arn(target, name, qualifier);
    let stored:Option<String>=db.query_row("SELECT document FROM lambda_policies WHERE account=?1 AND region=?2 AND name=?3 AND qualifier=?4",params![target.account,target.region,name,qualifier],|r|r.get(0)).optional()?;
    let policy = stored
        .map(|value| serde_json::from_str::<Value>(&value))
        .transpose()?
        .unwrap_or(json!({"Statement":[]}));
    let mut context = BTreeMap::from([
        ("lambda:functionurlauthtype".into(), auth_type.to_owned()),
        ("lambda:invokedviafunctionurl".into(), "true".into()),
        ("aws:requestedregion".into(), target.region.clone()),
        ("aws:resourceaccount".into(), target.account.clone()),
        ("aws:securetransport".into(), "false".into()),
        ("aws:sourceip".into(), source_ip.to_string()),
        ("aws:currenttime".into(), chrono::Utc::now().to_rfc3339()),
        (
            "aws:epochtime".into(),
            chrono::Utc::now().timestamp().to_string(),
        ),
    ]);
    let tags:String=db.query_row("SELECT tags FROM lambda_functions WHERE account=?1 AND region=?2 AND name=?3 AND version='$LATEST'",params![target.account,target.region,name],|r|r.get(0))?;
    if let Some(tags) = serde_json::from_str::<Value>(&tags)?.as_object() {
        for (key, value) in tags {
            if let Some(value) = value.as_str() {
                context.insert(
                    format!("aws:resourcetag/{}", key.to_lowercase()),
                    value.into(),
                );
            }
        }
    }
    let mut identity_policies = Vec::new();
    let mut boundary = None;
    let mut principal_arn = String::new();
    let mut identity_arn = String::new();
    let mut root = false;
    let mut identity_exists = false;
    let mut federation = false;
    let mut session_snapshot = Value::Null;
    if let Some((caller, evidence)) = caller {
        let identity = caller.identity.as_ref().ok_or_else(http::forbidden)?;
        principal_arn = required(identity, "Arn")?.into();
        let credential = &evidence["Credential"];
        federation = credential["SessionType"] == "Federation";
        identity_arn = if federation {
            credential["IssuerArn"]
                .as_str()
                .ok_or_else(|| {
                    Error::unsupported(
                        "Authorization for federation sessions created without issuer metadata",
                    )
                })?
                .into()
        } else {
            credential["RoleArn"]
                .as_str()
                .unwrap_or(&principal_arn)
                .into()
        };
        root = principal_arn.ends_with(":root");
        context.insert(
            "aws:principalarn".into(),
            if federation {
                principal_arn.clone()
            } else {
                identity_arn.clone()
            },
        );
        context.insert("aws:principalaccount".into(), caller.account.clone());
        context.insert("aws:userid".into(), required(identity, "UserId")?.into());
        context.insert(
            "aws:principaltype".into(),
            if root {
                "Account"
            } else if federation {
                "FederatedUser"
            } else if credential["SessionType"] == "Role" {
                "AssumedRole"
            } else {
                "User"
            }
            .into(),
        );
        if credential["Temporary"] == true && !federation {
            context.insert("aws:multifactorauthpresent".into(), "false".into());
        }
        if let Some(value) = credential["SourceIdentity"].as_str() {
            context.insert("aws:sourceidentity".into(), value.into());
        }
        let identity_id = if federation {
            credential["IssuerId"]
                .as_str()
                .ok_or_else(|| Error::unsupported("Federation issuer ID is missing"))?
        } else {
            required(identity, "UserId")?
                .split(':')
                .next()
                .expect("principal ID")
        };
        let snapshot = if let Some(value) = evidence.get("Policies").filter(|v| !v.is_null()) {
            value.clone()
        } else {
            crate::iam_identity::snapshot(db, caller, identity_id)?
        };
        session_snapshot = snapshot.clone();
        if snapshot["Entity"].is_object() {
            let entity = &snapshot["Entity"];
            identity_exists = true;
            identity_arn = required(entity, "Arn")?.into();
            if !federation {
                context.insert("aws:principalarn".into(), identity_arn.clone());
                if entity.get("UserId").is_some() {
                    principal_arn = identity_arn.clone();
                }
            }
            if !federation && let Some(username) = entity["UserName"].as_str() {
                context.insert("aws:username".into(), username.into());
            }
            identity_policies = snapshot["Policies"]
                .as_array()
                .expect("policy snapshot")
                .clone();
            boundary = snapshot
                .get("Boundary")
                .filter(|value| !value.is_null())
                .cloned();
            if let Some(tags) = entity["Tags"].as_array() {
                for tag in tags {
                    if let (Some(key), Some(value)) = (tag["Key"].as_str(), tag["Value"].as_str()) {
                        context.insert(
                            format!("aws:principaltag/{}", key.to_lowercase()),
                            value.into(),
                        );
                    }
                }
            }
        }
        if let Some(tags) = credential["PrincipalTags"]
            .as_object()
            .or_else(|| credential["SessionTags"].as_object())
        {
            for (key, value) in tags {
                if let Some(value) = value.as_str() {
                    context.insert(
                        format!("aws:principaltag/{}", key.to_lowercase()),
                        value.into(),
                    );
                }
            }
        }
    } else {
        context.insert("aws:principalaccount".into(), "anonymous".into());
        context.insert("aws:principaltype".into(), "Anonymous".into());
        context.insert("aws:userid".into(), "anonymous".into());
    }
    let context = context.into_iter().map(|(key, value)| (key, json!(value))).collect();
    for action in ["lambda:InvokeFunctionUrl", "lambda:InvokeFunction"] {
        let mut identity_allow = root;
        for policy in &identity_policies {
            let (allow, deny) = evaluate(policy, action, &resource, &context)?;
            if deny {
                return Err(http::forbidden());
            }
            identity_allow |= allow;
        }
        if federation && identity_arn.ends_with(":root") { identity_allow = true; }
        let (session_allow, session_deny) = if let Some((_, evidence)) = caller {
            crate::iam_policy::session(&session_snapshot, &evidence["Credential"], action, &resource, &context)?
        } else { (true, false) };
        if session_deny { return Err(http::forbidden()); }
        identity_allow &= session_allow;
        let boundary_allow = if let Some(boundary) = &boundary {
            let (allow, deny) = evaluate(boundary, action, &resource, &context)?;
            if deny {
                return Err(http::forbidden());
            }
            allow
        } else {
            true
        };
        identity_allow &= boundary_allow;
        let mut resource_allow = false;
        for statement in statements(&policy)? {
            if !applies(statement, action, &resource, &context)? {
                continue;
            }
            let principal = statement
                .get("Principal")
                .ok_or_else(|| Error::unsupported("Resource policies without Principal"))?;
            let principals = if principal.is_string() {
                strings(principal)?
            } else if let Some(aws) = principal.get("AWS") {
                strings(aws)?
            } else {
                continue;
            };
            let mut matched = false;
            for principal in principals {
                let account_grant = caller.is_some_and(|(caller, _)| {
                    principal == caller.account
                        || principal
                            == format!("arn:{}:iam::{}:root", caller.partition(), caller.account)
                });
                let direct =
                    principal == "*" || (!principal_arn.is_empty() && principal == principal_arn);
                let entity_grant = identity_exists && principal == identity_arn;
                if direct || entity_grant || account_grant {
                    if statement["Effect"] == "Deny" {
                        return Err(http::forbidden());
                    }
                    // Account principals delegate to identity policies. Role principals retain their boundary.
                    matched |= if account_grant {
                        identity_allow
                    } else if direct {
                        true
                    } else {
                        boundary_allow && session_allow
                    };
                }
            }
            if statement["Effect"] == "Allow" {
                resource_allow |= matched;
            }
        }
        let same_account = caller.is_some_and(|(caller, _)| caller.account == target.account);
        let granted = if caller.is_none() {
            resource_allow
        } else if same_account {
            identity_allow || resource_allow
        } else {
            identity_allow && resource_allow
        };
        if !granted {
            return Err(http::forbidden());
        }
    }
    Ok(())
}
