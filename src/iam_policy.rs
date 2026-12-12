//! Shared IAM statement and condition evaluation for identity and resource grants.
use crate::Error;
use serde_json::Value;
use std::{collections::BTreeMap, net::IpAddr};

pub(crate) fn aws_principal(value: &str) -> bool {
    let account = |value: &str| value.len() == 12 && value.bytes().all(|b| b.is_ascii_digit());
    if value == "*" || account(value) { return true; }
    let parts: Vec<_> = value.splitn(6, ':').collect();
    if parts.len() != 6 || parts[0] != "arn" || !matches!(parts[1], "aws" | "aws-cn" | "aws-us-gov")
        || !parts[3].is_empty() || !account(parts[4]) || value.contains(['*', '?']) { return false; }
    let resource = parts[5];
    match parts[2] {
        "iam" => resource == "root" || ["user/", "role/"].iter().any(|prefix|
            resource.strip_prefix(prefix).is_some_and(|path| !path.is_empty() && !path.ends_with('/'))),
        "sts" => resource.strip_prefix("assumed-role/").is_some_and(|path|
            path.split_once('/').is_some_and(|(role, session)| !role.is_empty() && !session.is_empty()))
            || resource.strip_prefix("federated-user/").is_some_and(|name| !name.is_empty()),
        _ => false,
    }
}

pub(crate) fn statements(policy: &Value) -> Result<Vec<&Value>, Error> {
    match &policy["Statement"] {
        Value::Array(values) => Ok(values.iter().collect()),
        value if value.is_object() => Ok(vec![value]),
        _ => Err(Error::unsupported("Invalid IAM Statement")),
    }
}
pub(crate) fn strings(value: &Value) -> Result<Vec<&str>, Error> {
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
pub(crate) fn evaluate(
    policy: &Value,
    action: &str,
    resource: &str,
    context: &BTreeMap<String, Value>,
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
pub(crate) fn applies(
    statement: &Value,
    action: &str,
    resource: &str,
    context: &BTreeMap<String, Value>,
) -> Result<bool, Error> {
    // AWS accepts the bare and legacy :* ARN for these group-management actions.
    // Match aliases within each statement so NotResource and explicit denies stay intact.
    let alias = if matches!(
        action.to_ascii_lowercase().as_str(),
        "logs:createloggroup"
            | "logs:deleteloggroup"
            | "logs:putretentionpolicy"
            | "logs:deleteretentionpolicy"
            | "logs:tagloggroup"
    ) {
        resource.split_once(":log-group:").and_then(|(_, name)| {
            let bare = name.strip_suffix(":*").unwrap_or(name);
            (!bare.is_empty() && !bare.contains([':', '*', '?'])).then(|| {
                resource
                    .strip_suffix(":*")
                    .map(str::to_owned)
                    .unwrap_or_else(|| format!("{resource}:*"))
            })
        })
    } else {
        None
    };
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
                // An unresolved exclusion must not turn NotResource into an allow-all grant.
                if invert {
                    return Ok(false);
                }
                continue;
            };
            matched |= if ignore_case {
                wildcard(
                    &pattern.text.to_ascii_lowercase(),
                    &value.to_ascii_lowercase(),
                    &pattern.wildcards,
                )
            } else {
                wildcard(&pattern.text, value, &pattern.wildcards)
                    || alias
                        .as_ref()
                        .is_some_and(|alias| wildcard(&pattern.text, alias, &pattern.wildcards))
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

// A service principal has no identity-policy grant. Its resource policy must allow
// the service (or everyone), and an applicable explicit deny always wins.
#[cfg(feature = "sns")]
pub(crate) fn service_grants(policy: &Value, service: &str, action: &str, resource: &str,
    context: &BTreeMap<String, Value>) -> Result<bool, Error> {
    if policy.is_null() { return Ok(false); }
    let mut allowed = false;
    for statement in statements(policy)? {
        if !applies(statement, action, resource, context)? { continue; }
        let (principal, inverted) = match (statement.get("Principal"),statement.get("NotPrincipal")) {
            (Some(value),None) => (value,false),
            (None,Some(value)) => (value,true),
            _ => return Err(Error::unsupported("Invalid resource policy principal")),
        };
        let mut matched = principal == "*";
        if let Some(aws) = principal.get("AWS") { matched |= strings(aws)?.contains(&"*"); }
        if let Some(services) = principal.get("Service") { matched |= strings(services)?.contains(&service); }
        if matched != inverted {
            if statement["Effect"] == "Deny" { return Ok(false); }
            allowed |= statement["Effect"] == "Allow";
        }
    }
    Ok(allowed)
}
fn scalar(value: &Value) -> Result<String, Error> {
    match value {
        Value::String(value) => Ok(value.clone()),
        Value::Bool(_) | Value::Number(_) => Ok(value.to_string()),
        _ => Err(Error::unsupported("Invalid IAM condition value")),
    }
}
struct Expanded {
    text: String,
    // Only wildcards written in the policy may act as patterns; substituted values are literal.
    wildcards: Vec<usize>,
}
fn expand(value: &str, context: &BTreeMap<String, Value>) -> Result<Option<Expanded>, Error> {
    let mut rest = value;
    let mut text = String::new();
    let mut wildcards = Vec::new();
    while let Some((before, after)) = rest.split_once("${") {
        wildcards.extend(
            before
                .bytes()
                .enumerate()
                .filter_map(|(i, b)| matches!(b, b'*' | b'?').then_some(text.len() + i)),
        );
        text.push_str(before);
        let (key, tail) = after
            .split_once('}')
            .ok_or_else(|| Error::unsupported("Invalid IAM variable"))?;
        if matches!(key, "*" | "?" | "$") {
            text.push_str(key);
        } else {
            let Some(value) = context.get(&key.to_lowercase()).filter(|v| !v.is_null()) else {
                return Ok(None);
            };
            text.push_str(&scalar(value)?);
        }
        rest = tail;
    }
    wildcards.extend(
        rest.bytes()
            .enumerate()
            .filter_map(|(i, b)| matches!(b, b'*' | b'?').then_some(text.len() + i)),
    );
    text.push_str(rest);
    Ok(Some(Expanded { text, wildcards }))
}
fn wildcard(pattern: &str, value: &str, wildcards: &[usize]) -> bool {
    let (pattern, value) = (
        pattern.char_indices().collect::<Vec<_>>(),
        value.chars().collect::<Vec<_>>(),
    );
    let (mut p, mut v, mut star, mut retry) = (0, 0, None, 0);
    while v < value.len() {
        if p < pattern.len()
            && ((pattern[p].1 == '?' && wildcards.contains(&pattern[p].0))
                || (pattern[p].1 == value[v]
                    && !(pattern[p].1 == '*' && wildcards.contains(&pattern[p].0))))
        {
            p += 1;
            v += 1;
        } else if p < pattern.len() && pattern[p].1 == '*' && wildcards.contains(&pattern[p].0) {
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
    while p < pattern.len() && pattern[p].1 == '*' && wildcards.contains(&pattern[p].0) {
        p += 1;
    }
    p == pattern.len()
}
fn conditions_match(conditions: &Value, context: &BTreeMap<String, Value>) -> Result<bool, Error> {
    let conditions = conditions
        .as_object()
        .ok_or_else(|| Error::unsupported("Invalid IAM Condition"))?;
    for (operator, entries) in conditions {
        let (operator, quantifier) = if let Some(op) = operator.strip_prefix("ForAllValues:") {
            (op, Some(true))
        } else if let Some(op) = operator.strip_prefix("ForAnyValue:") {
            (op, Some(false))
        } else {
            (operator.as_str(), None)
        };
        let (operator, if_exists) = operator
            .strip_suffix("IfExists")
            .map(|op| (op, true))
            .unwrap_or((operator, false));
        if !matches!(
            operator,
            "Null"
                | "BinaryEquals"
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
                "kms:calleraccount"
                    | "kms:viaservice"
                    | "kms:encryptioncontextkeys"
                    | "kms:requestalias"
                    | "kms:resourcealiases"
                    | "kms:keyspec"
                    | "kms:keyusage"
                    | "kms:keyorigin"
                    | "kms:multiregion"
                    | "kms:multiregionkeytype"
                    | "kms:encryptionalgorithm"
                    | "kms:signingalgorithm"
                    | "kms:macalgorithm"
                    | "kms:messagetype"
                    | "kms:rotationperiodindays"
                    | "kms:schedulekeydeletionpendingwindowindays"
                    | "kms:primaryregion"
                    | "kms:replicaregion"
                    | "kms:bypasspolicylockoutsafetycheck"
                    | "kms:grantoperations"
                    | "kms:grantconstrainttype"
                    | "kms:grantconstraintsourcearn"
                    | "kms:granteeprincipal"
                    | "kms:retiringprincipal"
                    | "kms:granteeserviceprincipal"
                    | "kms:retiringserviceprincipal"
                    | "kms:grantisforawsresource"
                    | "kms:reencryptonsamekey"
                    | "logs:destinationarn"
                    | "logs:loggeneratingresourcearns"
                    | "logs:deliverydestinationresourcearn"
                    | "lambda:functionurlauthtype"
                    | "lambda:invokedviafunctionurl"
                    | "lambda:eventsourcetoken"
                    | "aws:requestedregion"
                    | "aws:resourceaccount"
                    | "aws:securetransport"
                    | "aws:sourceip"
                    | "aws:useragent"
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
                    | "aws:sourceowner"
                    | "sns:endpoint"
                    | "sns:protocol"
                    | "states:statemachinequalifier"
                    | "aws:principalorgid"
                    | "aws:tagkeys"
                    | "aws:principalisawsservice"
                    | "aws:principalservicename"
                    | "sts:externalid"
                    | "sts:rolesessionname"
                    | "sts:sourceidentity"
                    | "sts:transitivetagkeys"
                    | "dynamodb:leadingkeys"
                    | "dynamodb:firstpartitionkeyvalues"
                    | "dynamodb:attributes"
                    | "dynamodb:enclosingoperation"
                    | "dynamodb:returnvalues"
                    | "dynamodb:returnconsumedcapacity"
                    | "dynamodb:select"
                    | "ssm:overwrite"
                    | "ssm:recursive"
                    | "ssm:policies"
                    | "secretsmanager:secretid"
                    | "secretsmanager:secretprimaryregion"
                    | "secretsmanager:name"
                    | "secretsmanager:description"
                    | "secretsmanager:kmskeyid"
                    | "secretsmanager:versionid"
                    | "secretsmanager:versionstage"
                    | "secretsmanager:blockpublicpolicy"
                    | "secretsmanager:forcedeletewithoutrecovery"
                    | "secretsmanager:recoverywindowindays"
                    | "secretsmanager:forceoverwritereplicasecret"
                    | "secretsmanager:addreplicaregions"
                    | "iam:permissionsboundary"
                    | "iam:policyarn"
                    | "iam:awsservicename"
                    | "iam:passedtoservice"
                    | "iam:associatedresourcearn"
            ) && !key.starts_with("aws:principaltag/")
                && !key.starts_with("aws:resourcetag/")
                && !key.starts_with("aws:requesttag/")
                && !key.starts_with("iam:resourcetag/")
                && !key.starts_with("secretsmanager:resourcetag/")
                && !key.starts_with("ssm:resourcetag/")
                && !key.starts_with("kms:encryptioncontext:")
            {
                return Err(Error::unsupported(&format!("IAM condition key {key}")));
            }
            let actual = context.get(&key).filter(|v| !v.is_null());
            let actual: Vec<&Value> = actual
                .map(|v| {
                    v.as_array()
                        .map(|a| a.iter().collect())
                        .unwrap_or_else(|| vec![v])
                })
                .unwrap_or_default();
            let expected: Vec<&Value> = expected
                .as_array()
                .map(|a| a.iter().collect())
                .unwrap_or_else(|| vec![expected]);
            if operator == "Null" {
                if !expected
                    .iter()
                    .map(|v| scalar(v))
                    .collect::<Result<Vec<_>, _>>()?
                    .iter()
                    .any(|v| v == if actual.is_empty() { "true" } else { "false" })
                {
                    return Ok(false);
                }
                continue;
            }
            if actual.is_empty() {
                if if_exists || quantifier == Some(true) || (quantifier.is_none() && negative) {
                    continue;
                }
                return Ok(false);
            }
            let expected = expected
                .into_iter()
                .map(|v| scalar(v).and_then(|v| expand(&v, context)))
                .collect::<Result<Vec<_>, _>>()?;
            if expected.iter().any(Option::is_none) {
                // Missing policy variables invalidate the condition, including negations.
                return Ok(false);
            }
            let all = quantifier.unwrap_or(negative);
            let mut matched = all;
            for actual in actual {
                let actual = if let Some(binary) = actual.get("B").and_then(Value::as_str) {
                    if operator != "BinaryEquals" { return Err(Error::unsupported("Binary IAM context requires BinaryEquals")); }
                    binary.to_owned()
                } else { scalar(actual)? };
                let mut any = false;
                for expected in expected.iter().flatten() {
                    any |= compare(operator, &actual, expected)?;
                }
                let accepts = any != negative;
                if all {
                    matched &= accepts;
                } else {
                    matched |= accepts;
                }
            }
            if !matched {
                return Ok(false);
            }
        }
    }
    Ok(true)
}
fn compare(operator: &str, actual: &str, expanded: &Expanded) -> Result<bool, Error> {
    let expected = expanded.text.as_str();
    Ok(match operator {
        "StringEquals" | "StringNotEquals" | "Bool" => actual == expected,
        "BinaryEquals" => {
            use base64::{Engine, engine::general_purpose::STANDARD};
            STANDARD.decode(actual).map_err(|_| Error::unsupported("Invalid binary IAM context"))?
                == STANDARD.decode(expected).map_err(|_| Error::unsupported("Invalid binary IAM condition"))?
        },
        "StringEqualsIgnoreCase" | "StringNotEqualsIgnoreCase" => {
            actual.eq_ignore_ascii_case(&expected)
        }
        "StringLike" | "StringNotLike" | "ArnEquals" | "ArnNotEquals" | "ArnLike"
        | "ArnNotLike" => wildcard(expected, actual, &expanded.wildcards),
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
                .parse::<bigdecimal::BigDecimal>()
                .map_err(|_| Error::unsupported("Non-numeric IAM context"))?;
            let b = expected
                .parse::<bigdecimal::BigDecimal>()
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
            let b = chrono::DateTime::parse_from_rfc3339(expected)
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
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn matches(condition: Value, context: Value) -> bool {
        let policy = json!({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"iam:TagUser","Resource":"*","Condition":condition}]});
        evaluate(
            &policy,
            "iam:TagUser",
            "arn:aws:iam::000000000000:user/a",
            &serde_json::from_value(context).unwrap(),
        )
        .unwrap()
        .0
    }

    #[test]
    fn set_operators_quantify_actual_values_and_handle_absence() {
        for (operator, actual, expected) in [
            ("ForAllValues:StringEquals", json!(["Team", "Owner"]), true),
            ("ForAllValues:StringEquals", json!(["Team", "Admin"]), false),
            ("ForAllValues:StringEquals", json!([]), true),
            ("ForAnyValue:StringEquals", json!([]), false),
            ("ForAnyValue:StringEquals", json!(["Team", "Admin"]), true),
            (
                "ForAllValues:StringNotEquals",
                json!(["Team", "Admin"]),
                false,
            ),
            (
                "ForAnyValue:StringNotEquals",
                json!(["Team", "Admin"]),
                true,
            ),
            ("StringNotEquals", json!(["Team", "Admin"]), false),
        ] {
            assert_eq!(
                matches(
                    json!({operator:{"aws:TagKeys":["Team","Owner"]}}),
                    json!({"aws:tagkeys":actual})
                ),
                expected,
                "{operator}"
            );
        }
        assert!(matches(
            json!({"ForAllValues:StringEquals":{"aws:TagKeys":["Team"]}}),
            json!({})
        ));
        assert!(!matches(
            json!({"ForAllValues:StringEquals":{"aws:TagKeys":["Team"]},"Null":{"aws:TagKeys":"false"}}),
            json!({})
        ));
        assert!(matches(
            json!({"StringEqualsIfExists":{"aws:RequestTag/Team":"dev"}}),
            json!({})
        ));
    }

    #[test]
    fn numeric_conditions_do_not_round_large_integers() {
        assert!(!matches(
            json!({"NumericEquals":{"aws:PrincipalTag/Number":"9007199254740993"}}),
            json!({"aws:principaltag/number":"9007199254740992"})
        ));
        assert!(matches(
            json!({"NumericGreaterThan":{"aws:PrincipalTag/Number":"9007199254740992"}}),
            json!({"aws:principaltag/number":"9007199254740993"})
        ));
    }

    #[test]
    fn numeric_json_conditions_preserve_decimal_precision() {
        let condition = serde_json::from_str(
            r#"{"NumericEquals":{"aws:PrincipalTag/Number":0.12345678901234567891}}"#,
        )
        .unwrap();
        assert!(!matches(
            condition,
            json!({"aws:principaltag/number":"0.12345678901234567890"})
        ));
    }

    #[test]
    fn unresolved_condition_variables_do_not_grant_negated_access() {
        for operator in [
            "StringNotEquals",
            "StringNotLike",
            "ArnNotLike",
            "NumericNotEquals",
        ] {
            assert!(!matches(
                json!({operator:{"aws:PrincipalTag/Number":"${aws:username}"}}),
                json!({"aws:principaltag/number":"1"}),
            ));
        }
    }

    #[test]
    fn policy_variables_cannot_inject_wildcards() {
        let context = serde_json::from_value(json!({"aws:principaltag/scope":"*"})).unwrap();
        let policy = json!({"Statement":[{"Effect":"Allow","Action":"iam:CreateUser","Resource":"arn:aws:iam::*:user/${aws:PrincipalTag/Scope}"}]});
        assert_eq!(
            evaluate(
                &policy,
                "iam:CreateUser",
                "arn:aws:iam::000000000000:user/admin",
                &context
            )
            .unwrap(),
            (false, false)
        );
        assert!(!matches(
            json!({"StringLike":{"aws:RequestTag/Name":"${aws:PrincipalTag/Scope}"}}),
            json!({"aws:requesttag/name":"admin","aws:principaltag/scope":"*"})
        ));
        assert!(matches(
            json!({"StringLike":{"aws:RequestTag/Name":"${aws:PrincipalTag/Scope}*"}}),
            json!({"aws:requesttag/name":"*admin","aws:principaltag/scope":"*"})
        ));
        assert!(matches(
            json!({"StringLike":{"aws:RequestTag/Name":"${*}${?}${$}"}}),
            json!({"aws:requesttag/name":"*?$"})
        ));
        assert!(matches(
            json!({"StringLike":{"aws:RequestTag/Name":"*end"}}),
            json!({"aws:requesttag/name":"*middle-end"})
        ));
    }

    #[test]
    fn unresolved_resource_variables_do_not_grant_negated_access() {
        for resource in ["Resource", "NotResource"] {
            let policy = json!({"Statement":[{"Effect":"Allow","Action":"iam:GetUser",resource:"arn:aws:iam::*:user/${aws:username}"}]});
            assert_eq!(
                evaluate(
                    &policy,
                    "iam:GetUser",
                    "arn:aws:iam::000000000000:user/a",
                    &BTreeMap::new()
                )
                .unwrap(),
                (false, false)
            );
        }
    }
}

#[cfg(any(
    feature = "sqs",
    feature = "sns",
    feature = "iam",
    feature = "logs",
    feature = "aps",
    feature = "elasticache",
    feature = "rdsdata",
    feature = "secretsmanager",
    feature = "ssm",
    feature = "sts", feature = "dynamodb", feature = "stepfunctions",
    feature = "kms"
))]
pub(crate) fn context(ctx: &crate::Context, entity: &Value) -> BTreeMap<String, Value> {
    use serde_json::json;
    let identity = ctx.identity.as_ref().expect("resolved caller");
    let now = chrono::Utc::now();
    let mut context = BTreeMap::from([
        (
            "aws:principalarn".into(),
            if identity["SessionType"] == "Federation" {
                identity["Arn"].clone()
            } else {
                entity["Arn"].clone()
            },
        ),
        ("aws:principalaccount".into(), json!(ctx.account)),
        ("aws:principalisawsservice".into(), json!(false)),
        ("aws:userid".into(), identity["UserId"].clone()),
        (
            "aws:principaltype".into(),
            json!(if identity["SessionType"] == "Federation" {
                "FederatedUser"
            } else if identity["Arn"].as_str().is_some_and(|arn| arn.ends_with(":root")) {
                "Account"
            } else if entity.get("RoleId").is_some() {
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
    if identity["SessionType"] != "Federation"
        && let Some(name) = entity.get("UserName")
    {
        context.insert("aws:username".into(), name.clone());
    }
    if matches!(identity["SessionType"].as_str(), Some("Role" | "Session")) {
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
    crate::request_metadata::policy_context(&mut context);
    context
}

// Session policies form a union, then constrain identity and role-principal grants.
// Direct session-principal resource grants bypass implicit denies, but never explicit denies.
pub(crate) fn session(
    snapshot: &Value,
    identity: &Value,
    action: &str,
    resource: &str,
    conditions: &BTreeMap<String, Value>,
) -> Result<(bool, bool), Error> {
    let inline = identity.get("SessionPolicy");
    let arns = identity["SessionPolicyArns"].as_array();
    let managed = if arns.is_some_and(|a| !a.is_empty()) {
        let policies = snapshot["SessionPolicies"]
            .as_array()
            .filter(|p| Some(p.len()) == arns.map(Vec::len))
            .ok_or_else(|| Error::unsupported("Missing session managed policy evidence"))?;
        policies.as_slice()
    } else {
        &[]
    };
    if inline.is_none() && managed.is_empty() {
        return Ok((identity["SessionType"] != "Federation", false));
    }
    let mut allow = false;
    let mut deny = false;
    for policy in inline.into_iter().chain(managed) {
        let result = evaluate(policy, action, resource, conditions)?;
        allow |= result.0;
        deny |= result.1;
    }
    Ok((allow, deny))
}

#[cfg(any(feature = "sns", feature = "rdsdata", feature = "secretsmanager", feature = "kms", feature = "ssm", feature = "sts", feature = "dynamodb", feature = "stepfunctions", feature = "sqs", feature = "logs", feature = "aps", feature = "elasticache"))]
pub(crate) fn grants(snapshot: &Value, ctx: &crate::Context, action: &str, resource: &str,
    conditions: &BTreeMap<String, Value>, policy: &Value, require_resource_policy: bool) -> Result<bool, Error> {
    let identity = ctx.identity.as_ref().expect("resolved caller");
    let mut allowed = identity["Arn"].as_str().is_some_and(|arn| arn.ends_with(":root"));
    for policy in snapshot["Policies"]
        .as_array()
        .ok_or_else(|| Error::internal("Invalid IAM policy snapshot"))?
    {
        let (allow, deny) = evaluate(policy, action, resource, conditions)?;
        if deny {
            return Ok(false);
        }
        allowed |= allow;
    }
    let federation = identity["SessionType"] == "Federation";
    if federation && snapshot["Entity"]["Arn"].as_str().is_some_and(|a| a.ends_with(":root")) {
        allowed = true;
    }
    let (session_allow, session_deny) = session(snapshot, identity, action, resource, conditions)?;
    if session_deny {
        return Ok(false);
    }
    let boundary = if snapshot["Boundary"].is_null() {
        true
    } else {
        let (allow, deny) =
            evaluate(&snapshot["Boundary"], action, resource, conditions)?;
        if deny {
            return Ok(false);
        }
        allow
    };
    let identity_allowed = allowed && boundary && session_allow;
    let mut resource_allowed = false;
    if !policy.is_null() {
        for statement in statements(policy)? {
            if !applies(statement, action, resource, conditions)? {
                continue;
            }
            let (principal, inverted) =
                match (statement.get("Principal"), statement.get("NotPrincipal")) {
                    (Some(value), None) => (value, false),
                    (None, Some(value)) => (value, true),
                    _ => return Err(Error::unsupported("Invalid resource policy principal")),
                };
            let principal = if principal.is_object() {
                principal.get("AWS").unwrap_or(&Value::Null)
            } else {
                principal
            };
            let mut matched = false;
            let mut grant = false;
            for principal in if principal.is_null() { Vec::new() } else { strings(principal)? } {
                let account = principal == ctx.account
                    || principal == format!("arn:{}:iam::{}:root", ctx.partition(), ctx.account);
                let direct = principal == "*" || identity["Arn"] == principal;
                let entity = snapshot["Entity"]["Arn"] == principal;
                matched |= account || direct || entity;
                grant |= if account {
                    identity_allowed
                } else if direct {
                    true
                } else {
                    entity && boundary && session_allow
                };
            }
            // AWS NotPrincipal denies apply to IAM principals with boundaries even if excluded.
            if statement["Effect"] == "Deny"
                && ((matched != inverted) || (inverted && !snapshot["Boundary"].is_null()))
            {
                return Ok(false);
            }
            if statement["Effect"] == "Allow" && if inverted { !matched } else { grant } {
                resource_allowed = true;
            }
        }
    }
    Ok(resource_allowed || (!require_resource_policy && identity_allowed))
}
