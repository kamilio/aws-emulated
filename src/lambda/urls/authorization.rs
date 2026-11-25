use super::*;
use std::net::IpAddr;

#[allow(clippy::too_many_arguments)]
pub(super) fn authorize(
    db: &Connection,
    target: &Context,
    name: &str,
    qualifier: &str,
    auth_type: &str,
    caller: Option<&Context>,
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
    if let Some(caller) = caller {
        let identity = caller.identity.as_ref().ok_or_else(http::forbidden)?;
        principal_arn = required(identity, "Arn")?.into();
        let has_credentials = table(db, "local_credentials")?;
        let stored: Option<String> = if has_credentials {
            db.query_row(
                "SELECT document FROM local_credentials WHERE id=?1",
                [&caller.access_key],
                |r| r.get(0),
            )
            .optional()?
        } else {
            None
        };
        let credential = stored
            .map(|s| serde_json::from_str::<Value>(&s))
            .transpose()?
            .unwrap_or(json!({}));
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
        if credential.get("SessionToken").is_some() && !federation {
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
        if let Some(entity) = entity(db, caller, identity_id)? {
            identity_exists = true;
            identity_arn = required(&entity, "Arn")?.into();
            if !federation {
                context.insert("aws:principalarn".into(), identity_arn.clone());
                if entity.get("UserId").is_some() {
                    principal_arn = identity_arn.clone();
                }
            }
            if !federation && let Some(username) = entity["UserName"].as_str() {
                context.insert("aws:username".into(), username.into());
            }
            collect(db, caller, &entity, &mut identity_policies)?;
            if let Some(groups) = entity["Groups"].as_array() {
                for group in groups {
                    let name = group
                        .as_str()
                        .ok_or_else(|| Error::internal("Invalid IAM group"))?;
                    let value:Option<String>=db.query_row("SELECT document FROM iam_resources WHERE account=?1 AND partition=?2 AND kind='Group' AND name=?3",params![caller.account,caller.partition(),name],|r|r.get(0)).optional()?;
                    if let Some(value) = value {
                        collect(
                            db,
                            caller,
                            &serde_json::from_str(&value)?,
                            &mut identity_policies,
                        )?;
                    }
                }
            }
            if let Some(arn) = entity["PermissionsBoundary"]["PermissionsBoundaryArn"].as_str() {
                boundary = Some(managed(db, caller, arn)?);
            }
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
    for action in ["lambda:InvokeFunctionUrl", "lambda:InvokeFunction"] {
        let mut identity_allow = root;
        for policy in &identity_policies {
            let (allow, deny) = evaluate(policy, action, &resource, &context)?;
            if deny {
                return Err(http::forbidden());
            }
            identity_allow |= allow;
        }
        // GetFederationToken currently accepts no session policies; only direct resource grants can authorize it.
        if federation {
            identity_allow = false;
        }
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
                let account_grant = caller.is_some_and(|caller| {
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
                        boundary_allow && !federation
                    };
                }
            }
            if statement["Effect"] == "Allow" {
                resource_allow |= matched;
            }
        }
        let same_account = caller.is_some_and(|caller| caller.account == target.account);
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

fn table(db: &Connection, name: &str) -> Result<bool, Error> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",
        [name],
        |r| r.get(0),
    )?)
}
fn entity(db: &Connection, caller: &Context, id: &str) -> Result<Option<Value>, Error> {
    if !table(db, "iam_resources")? {
        return Ok(None);
    }
    let value:Option<String>=db.query_row("SELECT document FROM iam_resources WHERE account=?1 AND partition=?2 AND kind IN ('User','Role') AND (json_extract(document,'$.UserId')=?3 OR json_extract(document,'$.RoleId')=?3)",params![caller.account,caller.partition(),id],|r|r.get(0)).optional()?;
    Ok(value.map(|s| serde_json::from_str(&s)).transpose()?)
}
fn managed(db: &Connection, caller: &Context, arn: &str) -> Result<Value, Error> {
    if let Some(path) = arn.strip_prefix(&format!("arn:{}:iam::aws:policy/", caller.partition())) {
        return crate::iam_catalog::catalog()
            .get(path)
            .and_then(|v| v.get("Document"))
            .cloned()
            .ok_or_else(|| Error::unsupported("Unknown AWS managed policy"));
    }
    let value:Option<String>=db.query_row("SELECT document FROM iam_resources WHERE account=?1 AND partition=?2 AND kind='Policy' AND json_extract(document,'$.Arn')=?3",params![caller.account,caller.partition(),arn],|r|r.get(0)).optional()?;
    let value: Value =
        serde_json::from_str(&value.ok_or_else(|| Error::internal("Missing attached policy"))?)?;
    let version = required(&value, "DefaultVersionId")?;
    Ok(serde_json::from_str(required(
        &value["Versions"][version],
        "Document",
    )?)?)
}
fn collect(
    db: &Connection,
    caller: &Context,
    entity: &Value,
    policies: &mut Vec<Value>,
) -> Result<(), Error> {
    if let Some(inline) = entity["InlinePolicies"].as_object() {
        for value in inline.values() {
            policies.push(serde_json::from_str(
                value
                    .as_str()
                    .ok_or_else(|| Error::internal("Invalid inline policy"))?,
            )?);
        }
    }
    if let Some(attached) = entity["AttachedPolicies"].as_array() {
        for arn in attached {
            policies.push(managed(
                db,
                caller,
                arn.as_str()
                    .ok_or_else(|| Error::internal("Invalid policy ARN"))?,
            )?);
        }
    }
    Ok(())
}
fn statements(policy: &Value) -> Result<Vec<&Value>, Error> {
    match &policy["Statement"] {
        Value::Array(values) => Ok(values.iter().collect()),
        value if value.is_object() => Ok(vec![value]),
        _ => Err(Error::unsupported("Invalid IAM Statement")),
    }
}
fn strings(value: &Value) -> Result<Vec<&str>, Error> {
    match value {
        Value::String(value) => Ok(vec![value]),
        Value::Array(values) => values
            .iter()
            .map(|value| {
                value
                    .as_str()
                    .ok_or_else(|| Error::unsupported("Invalid IAM string list"))
            })
            .collect(),
        _ => Err(Error::unsupported("Invalid IAM string list")),
    }
}
fn evaluate(
    policy: &Value,
    action: &str,
    resource: &str,
    context: &BTreeMap<String, String>,
) -> Result<(bool, bool), Error> {
    let mut allow = false;
    let mut deny = false;
    for statement in statements(policy)? {
        if applies(statement, action, resource, context)? {
            if statement.get("Principal").is_some() || statement.get("NotPrincipal").is_some() {
                return Err(Error::unsupported("Principal in identity policy"));
            }
            allow |= statement["Effect"] == "Allow";
            deny |= statement["Effect"] == "Deny";
        }
    }
    Ok((allow, deny))
}
fn applies(
    statement: &Value,
    action: &str,
    resource: &str,
    context: &BTreeMap<String, String>,
) -> Result<bool, Error> {
    for (positive, negative, value, ignore_case) in [
        ("Action", "NotAction", action, true),
        ("Resource", "NotResource", resource, false),
    ] {
        let (patterns, invert) = match (statement.get(positive), statement.get(negative)) {
            (Some(value), None) => (value, false),
            (None, Some(value)) => (value, true),
            _ => return Err(Error::unsupported("Invalid IAM action/resource selection")),
        };
        let mut matched = false;
        for pattern in strings(patterns)? {
            let Some(pattern) = expand(pattern, context)? else {
                continue;
            };
            matched |= if ignore_case {
                wildcard(&pattern.to_ascii_lowercase(), &value.to_ascii_lowercase())
            } else {
                wildcard(&pattern, value)
            };
        }
        if matched == invert {
            return Ok(false);
        }
    }
    if !matches!(statement["Effect"].as_str(), Some("Allow" | "Deny")) {
        return Err(Error::unsupported("Invalid IAM Effect"));
    }
    if let Some(conditions) = statement.get("Condition") {
        return conditions_match(conditions, context);
    }
    Ok(true)
}
fn expand(value: &str, context: &BTreeMap<String, String>) -> Result<Option<String>, Error> {
    let mut rest = value;
    let mut result = String::new();
    while let Some((before, after)) = rest.split_once("${") {
        result.push_str(before);
        let (key, tail) = after
            .split_once('}')
            .ok_or_else(|| Error::unsupported("Invalid IAM variable"))?;
        let Some(value) = context.get(&key.to_lowercase()) else {
            return Ok(None);
        };
        result.push_str(value);
        rest = tail;
    }
    result.push_str(rest);
    Ok(Some(result))
}
fn wildcard(pattern: &str, value: &str) -> bool {
    let (pattern, value) = (pattern.as_bytes(), value.as_bytes());
    let (mut p, mut v, mut star, mut retry) = (0, 0, None, 0);
    while v < value.len() {
        if p < pattern.len() && (pattern[p] == b'?' || pattern[p] == value[v]) {
            p += 1;
            v += 1;
        } else if p < pattern.len() && pattern[p] == b'*' {
            star = Some(p);
            p += 1;
            retry = v;
        } else if let Some(position) = star {
            p = position + 1;
            retry += 1;
            v = retry;
        } else {
            return false;
        }
    }
    while p < pattern.len() && pattern[p] == b'*' {
        p += 1;
    }
    p == pattern.len()
}
fn conditions_match(conditions: &Value, context: &BTreeMap<String, String>) -> Result<bool, Error> {
    let conditions = conditions
        .as_object()
        .ok_or_else(|| Error::unsupported("Invalid IAM Condition"))?;
    for (operator, entries) in conditions {
        if operator.starts_with("ForAllValues:") || operator.starts_with("ForAnyValue:") {
            return Err(Error::unsupported("IAM multivalued condition operators"));
        }
        let (operator, if_exists) = operator
            .strip_suffix("IfExists")
            .map(|op| (op, true))
            .unwrap_or((operator.as_str(), false));
        if !matches!(
            operator,
            "Null"
                | "Bool"
                | "StringEquals"
                | "StringNotEquals"
                | "StringEqualsIgnoreCase"
                | "StringNotEqualsIgnoreCase"
                | "StringLike"
                | "StringNotLike"
                | "ArnEquals"
                | "ArnNotEquals"
                | "ArnLike"
                | "ArnNotLike"
                | "IpAddress"
                | "NotIpAddress"
                | "NumericEquals"
                | "NumericNotEquals"
                | "NumericLessThan"
                | "NumericLessThanEquals"
                | "NumericGreaterThan"
                | "NumericGreaterThanEquals"
                | "DateEquals"
                | "DateNotEquals"
                | "DateLessThan"
                | "DateLessThanEquals"
                | "DateGreaterThan"
                | "DateGreaterThanEquals"
        ) {
            return Err(Error::unsupported(&format!(
                "IAM condition operator {operator}"
            )));
        }
        let negative = matches!(
            operator,
            "StringNotEquals"
                | "NumericNotEquals"
                | "DateNotEquals"
                | "StringNotEqualsIgnoreCase"
                | "StringNotLike"
                | "ArnNotEquals"
                | "ArnNotLike"
                | "NotIpAddress"
        );
        for (key, expected) in entries
            .as_object()
            .ok_or_else(|| Error::unsupported("Invalid IAM condition entries"))?
        {
            let key = key.to_lowercase();
            if !matches!(
                key.as_str(),
                "lambda:functionurlauthtype"
                    | "lambda:invokedviafunctionurl"
                    | "aws:requestedregion"
                    | "aws:resourceaccount"
                    | "aws:securetransport"
                    | "aws:sourceip"
                    | "aws:currenttime"
                    | "aws:epochtime"
                    | "aws:principalarn"
                    | "aws:principalaccount"
                    | "aws:userid"
                    | "aws:username"
                    | "aws:principaltype"
                    | "aws:multifactorauthpresent"
                    | "aws:sourceidentity"
                    | "aws:sourcearn"
                    | "aws:sourceaccount"
                    | "aws:principalorgid"
                    | "lambda:eventsourcetoken"
            ) && !key.starts_with("aws:principaltag/")
                && !key.starts_with("aws:resourcetag/")
            {
                return Err(Error::unsupported(&format!("IAM condition key {key}")));
            }
            let actual = context.get(&key);
            let values = expected
                .as_array()
                .map(|values| values.iter().collect::<Vec<_>>())
                .unwrap_or_else(|| vec![expected]);
            let expected = values
                .into_iter()
                .map(|value| match value {
                    Value::String(value) => Ok(value.clone()),
                    Value::Bool(_) | Value::Number(_) => Ok(value.to_string()),
                    _ => Err(Error::unsupported("Invalid IAM condition value")),
                })
                .collect::<Result<Vec<_>, _>>()?;
            if operator == "Null" {
                if !expected
                    .iter()
                    .any(|value| value == (if actual.is_none() { "true" } else { "false" }))
                {
                    return Ok(false);
                }
                continue;
            }
            let Some(actual) = actual else {
                if if_exists || negative {
                    continue;
                }
                return Ok(false);
            };
            let mut matched = false;
            for expected in expected {
                let Some(expected) = expand(&expected, context)? else {
                    continue;
                };
                matched |= match operator {
                    "StringEquals" | "StringNotEquals" | "Bool" => actual == &expected,
                    "StringEqualsIgnoreCase" | "StringNotEqualsIgnoreCase" => {
                        actual.eq_ignore_ascii_case(&expected)
                    }
                    "StringLike" | "StringNotLike" | "ArnEquals" | "ArnNotEquals" | "ArnLike"
                    | "ArnNotLike" => wildcard(&expected, actual),
                    "IpAddress" | "NotIpAddress" => expected
                        .parse::<ipnet::IpNet>()
                        .map_err(|_| Error::unsupported("Invalid IAM IP condition"))?
                        .contains(
                            &actual
                                .parse::<IpAddr>()
                                .map_err(|_| Error::internal("Invalid source IP"))?,
                        ),
                    "NumericEquals"
                    | "NumericNotEquals"
                    | "NumericLessThan"
                    | "NumericLessThanEquals"
                    | "NumericGreaterThan"
                    | "NumericGreaterThanEquals" => {
                        let a = actual
                            .parse::<f64>()
                            .map_err(|_| Error::unsupported("Non-numeric IAM context"))?;
                        let b = expected
                            .parse::<f64>()
                            .map_err(|_| Error::unsupported("Invalid numeric IAM condition"))?;
                        match operator {
                            "NumericEquals" => a == b,
                            "NumericNotEquals" => a == b,
                            "NumericLessThan" => a < b,
                            "NumericLessThanEquals" => a <= b,
                            "NumericGreaterThan" => a > b,
                            _ => a >= b,
                        }
                    }
                    "DateEquals"
                    | "DateNotEquals"
                    | "DateLessThan"
                    | "DateLessThanEquals"
                    | "DateGreaterThan"
                    | "DateGreaterThanEquals" => {
                        let a = chrono::DateTime::parse_from_rfc3339(actual)
                            .map_err(|_| Error::unsupported("Invalid date context"))?;
                        let b = chrono::DateTime::parse_from_rfc3339(&expected)
                            .map_err(|_| Error::unsupported("Invalid date condition"))?;
                        match operator {
                            "DateEquals" => a == b,
                            "DateNotEquals" => a == b,
                            "DateLessThan" => a < b,
                            "DateLessThanEquals" => a <= b,
                            "DateGreaterThan" => a > b,
                            _ => a >= b,
                        }
                    }
                    _ => {
                        return Err(Error::unsupported(&format!(
                            "IAM condition operator {operator}"
                        )));
                    }
                };
            }
            if matched == negative {
                return Ok(false);
            }
        }
    }
    Ok(true)
}
