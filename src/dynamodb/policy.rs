//! Resource policies share the table/stream transaction and the IAM evaluator.
use super::*;
use crate::iam_policy;

fn missing() -> Error {
    Error::new("PolicyNotFoundException", "No resource policy matches the requested revision")
}

pub(super) fn load(db: &Connection, resource: &str) -> Result<Value, Error> {
    let document: Option<String> = db.query_row(
        "SELECT policy FROM dynamodb_resource_policies WHERE arn=?1 AND policy IS NOT NULL",
        [resource], |r| r.get(0)).optional()?;
    Ok(document.map(|v| serde_json::from_str(&v)).transpose()?.unwrap_or(Value::Null))
}

fn principal(value: &str) -> bool {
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

fn parse(document: &str) -> Result<Value, Error> {
    if document.is_empty() || document.len() > 20 * 1024 {
        return Err(invalid("Policy must contain 1 to 20480 bytes, including whitespace"));
    }
    let malformed = || invalid("Policy must be a valid IAM resource policy document");
    let policy: Value = serde_json::from_str(document).map_err(|_| malformed())?;
    if !policy.is_object() || policy.get("Version").is_some_and(|v| !matches!(v.as_str(), Some("2012-10-17" | "2008-10-17"))) {
        return Err(malformed());
    }
    if policy.as_object().expect("object").keys().any(|key| !matches!(key.as_str(), "Version" | "Id" | "Statement"))
        || policy.get("Id").is_some_and(|v| !v.is_string()) { return Err(malformed()); }
    let statements = iam_policy::statements(&policy).map_err(|_| malformed())?;
    if statements.is_empty() { return Err(malformed()); }
    for statement in statements {
        if !statement.is_object() || !matches!(statement["Effect"].as_str(), Some("Allow" | "Deny")) {
            return Err(malformed());
        }
        if statement.as_object().expect("object").keys().any(|key| !matches!(key.as_str(),
            "Sid" | "Effect" | "Action" | "NotAction" | "Resource" | "NotResource" | "Principal" | "NotPrincipal" | "Condition"))
            || statement.get("Sid").is_some_and(|v| !v.is_string()) { return Err(malformed()); }
        for (positive, negative) in [("Action", "NotAction"), ("Resource", "NotResource"), ("Principal", "NotPrincipal")] {
            let value = match (statement.get(positive), statement.get(negative)) {
                (Some(value), None) | (None, Some(value)) => value,
                _ => return Err(malformed()),
            };
            let value = if positive == "Principal" && value.is_object() {
                let object = value.as_object().expect("object");
                if object.len() != 1 || !object.contains_key("AWS") {
                    return Err(Error::unsupported("DynamoDB resource policies require AWS principals"));
                }
                &value["AWS"]
            } else {
                if positive == "Principal" && value != "*" { return Err(malformed()); }
                value
            };
            let values = iam_policy::strings(value).map_err(|_| malformed())?;
            if values.is_empty() || values.iter().any(|v| v.is_empty()) { return Err(malformed()); }
            if positive == "Principal" && values.iter().any(|v| !principal(v)) { return Err(malformed()); }
        }
        if let Some(conditions) = statement.get("Condition") {
            let entries = conditions.as_object().ok_or_else(malformed)?;
            for entries in entries.values() {
                let entries = entries.as_object().ok_or_else(malformed)?;
                if entries.is_empty() || entries.values().any(|v| {
                    !(v.is_string() || v.is_number() || v.is_boolean()
                        || v.as_array().is_some_and(|a| !a.is_empty() && a.iter().all(|v| v.is_string() || v.is_number() || v.is_boolean())))
                }) { return Err(malformed()); }
            }
        }
    }
    Ok(policy)
}

pub(super) fn handle(db: &Connection, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let resource = required(input, "ResourceArn")?;
    if !resource.starts_with("arn:") { return Err(invalid("ResourceArn must be a table or stream ARN")); }
    let (table, stream) = if resource.contains("/stream/") {
        (None, Some(streams::load(db, ctx, resource)?.0))
    } else {
        (Some(super::load(db, ctx, resource)?.id), None)
    };
    let current: Option<(Option<String>, Option<String>, f64)> = db.query_row(
        "SELECT policy,revision,updated FROM dynamodb_resource_policies WHERE arn=?1",
        [resource], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?))).optional()?;
    let document = current.as_ref().and_then(|v| v.0.as_deref());
    let revision = current.as_ref().and_then(|v| v.1.as_deref());
    if action == "GetResourcePolicy" {
        return Ok(json!({"Policy":document.ok_or_else(missing)?,"RevisionId":revision}));
    }
    if let Some(expected) = input.get("ExpectedRevisionId") {
        let expected = expected.as_str().filter(|v| !v.is_empty() && v.len() <= 255)
            .ok_or_else(|| invalid("ExpectedRevisionId must contain 1 to 255 characters"))?;
        if !(revision == Some(expected) || (action == "PutResourcePolicy" && revision.is_none() && expected == "NO_POLICY")) {
            return Err(missing());
        }
    }
    let proposed = if action == "PutResourcePolicy" {
        let text = required(input, "Policy")?;
        let policy = parse(text)?;
        let confirmed = input.get("ConfirmRemoveSelfResourceAccess").map(|v|v.as_bool()
            .ok_or_else(||invalid("ConfirmRemoveSelfResourceAccess must be a boolean"))).transpose()?.unwrap_or(false);
        if !confirmed && !authorization::retains_access(db, ctx, resource, &policy)? {
            return Err(invalid("The new resource policy will not allow you to update the resource policy in the future"));
        }
        if document == Some(text) { return Ok(json!({"RevisionId":revision})); }
        Some(text)
    } else {
        if document.is_none() { return Ok(json!({})); }
        None
    };
    if current.as_ref().is_some_and(|v| now() - v.2 < 15.0) {
        return Err(Error::new("ResourceInUseException", "Wait 15 seconds before changing this resource policy again"));
    }
    let next = proposed.map(|_|uuid::Uuid::new_v4().to_string());
    db.execute("INSERT INTO dynamodb_resource_policies(arn,table_id,stream_id,policy,revision,updated) VALUES(?1,?2,?3,?4,?5,?6)
        ON CONFLICT(arn) DO UPDATE SET policy=excluded.policy,revision=excluded.revision,updated=excluded.updated",
        params![resource,table,stream,proposed,next,now()])?;
    Ok(json!({"RevisionId":next.as_deref().or(revision)}))
}
