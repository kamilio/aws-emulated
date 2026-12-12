//! Session restrictions are carried by credentials; managed policy references stay live in IAM.
use super::*;

fn malformed() -> Error {
    Error::new(
        "MalformedPolicyDocument",
        "Session policy must be a valid IAM identity policy",
    )
}

fn validate(policy: &Value) -> Result<(), Error> {
    if !policy.is_object()
        || policy
            .get("Version")
            .is_some_and(|v| v != "2012-10-17" && v != "2008-10-17")
    {
        return Err(malformed());
    }
    let statements = crate::iam_policy::statements(policy).map_err(|_| malformed())?;
    if statements.is_empty() {
        return Err(malformed());
    }
    for s in statements {
        if !s.is_object()
            || !matches!(s["Effect"].as_str(), Some("Allow" | "Deny"))
            || s.get("Principal").is_some()
            || s.get("NotPrincipal").is_some()
        {
            return Err(malformed());
        }
        for (a, b) in [("Action", "NotAction"), ("Resource", "NotResource")] {
            let value = match (s.get(a), s.get(b)) {
                (Some(v), None) | (None, Some(v)) => v,
                _ => return Err(malformed()),
            };
            let values = crate::iam_policy::strings(value).map_err(|_| malformed())?;
            if values.is_empty() || values.iter().any(|v| v.is_empty()) {
                return Err(malformed());
            }
        }
        if let Some(c) = s.get("Condition")
            && c.as_object()
                .is_none_or(|v| v.values().any(|v| !v.is_object()))
        {
            return Err(malformed());
        }
    }
    Ok(())
}

pub(super) fn parse(input: &Value, account: &str, partition: &str) -> Result<Value, Error> {
    let mut result = json!({});
    let mut size = 0;
    if let Some(value) = input.get("Policy") {
        let raw = value
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(malformed)?;
        if !raw
            .chars()
            .all(|c| matches!(c, '\t' | '\n' | '\r' | ' '..='\u{ff}'))
        {
            return Err(malformed());
        }
        size += raw.chars().count();
        let policy: Value = serde_json::from_str(raw).map_err(|_| malformed())?;
        validate(&policy)?;
        result["SessionPolicy"] = policy;
    }
    let mut arns = BTreeMap::new();
    for (field, value) in input
        .as_object()
        .ok_or_else(|| invalid("Invalid Query parameters"))?
    {
        if !field.starts_with("PolicyArns") {
            continue;
        }
        let index = field
            .strip_prefix("PolicyArns.member.")
            .and_then(|s| s.strip_suffix(".arn"))
            .and_then(|s| s.parse::<usize>().ok())
            .filter(|n| *n > 0)
            .ok_or_else(|| invalid("Invalid PolicyArns member"))?;
        let arn = value
            .as_str()
            .ok_or_else(|| invalid("Invalid session policy ARN"))?;
        let local = format!("arn:{partition}:iam::{account}:policy/");
        let aws = format!("arn:{partition}:iam::aws:policy/");
        if !arn
            .strip_prefix(&local)
            .or_else(|| arn.strip_prefix(&aws))
            .is_some_and(|p| !p.is_empty() && !p.contains(['*', '?']) && !p.ends_with('/'))
        {
            return Err(invalid(
                "Session policies must belong to the session's account and partition",
            ));
        }
        size += arn.chars().count();
        if arns.insert(index, arn).is_some() {
            return Err(invalid("Duplicate PolicyArns member"));
        }
    }
    if arns.len() > 10 || size > 2048 {
        return Err(invalid(
            "Session policies allow at most ten ARNs and 2048 plaintext characters",
        ));
    }
    if !arns.is_empty() {
        result["SessionPolicyArns"] = json!(arns.into_values().collect::<Vec<_>>());
    }
    Ok(result)
}

pub(super) fn apply(
    db: &Connection,
    input: &Value,
    session: &mut Value,
    remote: bool,
) -> Result<(), Error> {
    let fields = parse(
        input,
        required(session, "Account")?,
        required(session, "Partition")?,
    )?;
    if !remote {
        let ctx = Context {
            account: required(session, "Account")?.into(),
            region: match required(session, "Partition")? {
                "aws-cn" => "cn-north-1",
                "aws-us-gov" => "us-gov-west-1",
                _ => "us-east-1",
            }
            .into(),
            endpoint: String::new(),
            access_key: String::new(),
            identity: None,
        };
        for arn in fields["SessionPolicyArns"].as_array().into_iter().flatten() {
            let policy =
                crate::iam_identity::managed(db, &ctx, arn.as_str().expect("validated ARN"))
                    .map_err(|_| {
                        Error::new(
                            "MalformedPolicyDocument",
                            "Session managed policy does not exist",
                        )
                    })?;
            validate(&policy)?;
        }
    }
    session
        .as_object_mut()
        .expect("session")
        .extend(fields.as_object().expect("policy fields").clone());
    Ok(())
}

#[cfg(feature = "discovery")]
pub(super) async fn verify_remote(
    ctx: &Context,
    input: &Value,
    services: Option<&crate::discovery::Discovery>,
    remote: bool,
) -> Result<bool, Error> {
    let fields = parse(input, &ctx.account, ctx.partition())?;
    if !remote || fields["SessionPolicyArns"].is_null() {
        return Ok(false);
    }
    let mut owner = ctx.clone();
    owner.identity = Some(fields);
    let snapshot = crate::iam_identity::remote(services, &owner, &owner.account)
        .await
        .map_err(|_| {
            Error::new(
                "MalformedPolicyDocument",
                "Session managed policy owner is unavailable or policy does not exist",
            )
        })?;
    for policy in snapshot["SessionPolicies"]
        .as_array()
        .ok_or_else(malformed)?
    {
        validate(policy)?;
    }
    Ok(true)
}
