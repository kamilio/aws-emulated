use super::*;

pub(super) fn update(
    db: &Connection,
    ctx: &Context,
    queue: &Queue,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let invalid = |message| Error::new("InvalidParameterValue", message);
    let limit = |message| {
        let mut error = Error::new("OverLimit", message);
        error.status = axum::http::StatusCode::FORBIDDEN;
        error
    };
    let label = input["Label"].as_str().unwrap_or_default();
    if label.is_empty()
        || label.len() > 80
        || !label
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
    {
        return Err(invalid(
            "Label must contain 1 to 80 alphanumeric, hyphen or underscore characters",
        ));
    }
    let bad_policy = || {
        Error::new(
            "InvalidAttributeValue",
            "Queue policy must be an object with valid statements",
        )
    };
    let mut policy: Value = match queue.attributes.get("Policy").filter(|p| !p.is_empty()) {
        Some(raw) => serde_json::from_str(raw).map_err(|_| bad_policy())?,
        None => {
            json!({"Version":"2012-10-17","Id":format!("{}/SQSDefaultPolicy",queue_arn(ctx,&queue.account,&queue.name)),"Statement":[]})
        }
    };
    if !policy.is_object() {
        return Err(bad_policy());
    }
    let mut statements = match policy.get("Statement") {
        None => vec![],
        Some(Value::Array(values)) if values.iter().all(Value::is_object) => values.clone(),
        Some(statement) if statement.is_object() => vec![statement.clone()],
        _ => return Err(bad_policy()),
    };
    if action == "AddPermission" {
        let accounts = array_strings(input, "AWSAccountIds")
            .map_err(|_| invalid("AWSAccountIds must be an array of account IDs"))?;
        let actions = array_strings(input, "Actions")
            .map_err(|_| invalid("Actions must be an array of action names"))?;
        if accounts.is_empty() || actions.is_empty() {
            return Err(Error::new(
                "MissingParameter",
                "AWSAccountIds and Actions must contain at least one value",
            ));
        }
        if accounts
            .iter()
            .any(|id| id.len() != 12 || !id.bytes().all(|b| b.is_ascii_digit()))
        {
            return Err(invalid(
                "Permission principals must be twelve-digit AWS account IDs",
            ));
        }
        if actions.iter().any(|name| {
            !matches!(
                name.as_str(),
                "*" | "AddPermission"
                    | "CancelMessageMoveTask"
                    | "ChangeMessageVisibility"
                    | "CreateQueue"
                    | "DeleteMessage"
                    | "DeleteQueue"
                    | "GetQueueAttributes"
                    | "GetQueueUrl"
                    | "ListDeadLetterSourceQueues"
                    | "ListMessageMoveTasks"
                    | "ListQueues"
                    | "ListQueueTags"
                    | "PurgeQueue"
                    | "ReceiveMessage"
                    | "RemovePermission"
                    | "SendMessage"
                    | "SetQueueAttributes"
                    | "StartMessageMoveTask"
                    | "TagQueue"
                    | "UntagQueue"
            )
        }) {
            return Err(invalid(
                "Unknown SQS policy action; batch operations use their individual-message action",
            ));
        }
        if statements.iter().any(|statement| statement["Sid"] == label) {
            return Err(invalid("Permission label already exists"));
        }
        if statements.len() >= 20 || actions.len() > 7 || accounts.len() > 50 {
            return Err(limit(
                "SQS policies allow 20 statements, 50 principals and seven actions per statement",
            ));
        }
        let principals: Vec<_> = accounts
            .iter()
            .map(|id| json!(format!("arn:{}:iam::{id}:root", ctx.partition())))
            .collect();
        let actions: Vec<_> = actions
            .iter()
            .map(|action| json!(format!("SQS:{action}")))
            .collect();
        statements.push(json!({"Sid":label,"Effect":"Allow","Principal":{"AWS":if principals.len()==1{principals[0].clone()}else{json!(principals)}},"Action":if actions.len()==1{actions[0].clone()}else{json!(actions)},"Resource":queue_arn(ctx,&queue.account,&queue.name)}));
        let principals: usize = statements
            .iter()
            .flat_map(|s| [s.get("Principal"), s.get("NotPrincipal")])
            .flatten()
            .map(|p| {
                p.as_object()
                    .map(|o| o.values().map(|v| v.as_array().map_or(1, Vec::len)).sum())
                    .unwrap_or(1)
            })
            .sum();
        if principals > 50 {
            return Err(limit("SQS policies allow at most 50 principals"));
        }
    } else {
        let before = statements.len();
        statements.retain(|statement| statement["Sid"] != label);
        if before == statements.len() {
            return Err(invalid("Permission label does not exist"));
        }
    }
    let empty = statements.is_empty();
    policy["Statement"] = json!(statements);
    let document = policy.to_string();
    if action == "AddPermission" && document.len() > 8192 {
        return Err(limit("SQS policies cannot exceed 8192 bytes"));
    }
    let mut attributes = queue.attributes.clone();
    if empty {
        attributes.remove("Policy");
    } else {
        attributes.insert("Policy".into(), document);
    }
    db.execute(
        "UPDATE queues SET attributes=?1,modified=?2 WHERE id=?3",
        params![serde_json::to_string(&attributes)?, now() / 1000, queue.id],
    )?;
    Ok(json!({}))
}

pub(super) fn validate(document: &str) -> Result<(), Error> {
    use crate::iam_policy;
    let invalid = || Error::new("InvalidAttributeValue", "Policy must be a valid SQS resource policy within the policy quotas");
    if document.len() > 8192 { return Err(invalid()); }
    let policy: Value = serde_json::from_str(document).map_err(|_| invalid())?;
    let object = policy.as_object().ok_or_else(invalid)?;
    if object.keys().any(|k| !matches!(k.as_str(), "Version" | "Id" | "Statement"))
        || policy.get("Version").is_some_and(|v| !matches!(v.as_str(), Some("2012-10-17" | "2008-10-17")))
        || policy.get("Id").is_some_and(|v| !v.is_string()) { return Err(invalid()); }
    let statements = iam_policy::statements(&policy).map_err(|_| invalid())?;
    if statements.len() > 20 { return Err(invalid()); }
    let mut principals = 0;
    let mut labels = HashSet::new();
    for statement in statements {
        let object = statement.as_object().ok_or_else(invalid)?;
        if object.keys().any(|k| !matches!(k.as_str(), "Sid" | "Effect" | "Principal" | "NotPrincipal" | "Action" | "NotAction" | "Resource" | "NotResource" | "Condition"))
            || !matches!(statement["Effect"].as_str(), Some("Allow" | "Deny")) { return Err(invalid()); }
        if let Some(sid) = statement.get("Sid") {
            if !labels.insert(sid.as_str().ok_or_else(invalid)?) { return Err(invalid()); }
        }
        for (yes, no) in [("Action", "NotAction"), ("Resource", "NotResource"), ("Principal", "NotPrincipal")] {
            let value = match (statement.get(yes), statement.get(no)) {
                (Some(v), None) | (None, Some(v)) => v,
                _ => return Err(invalid()),
            };
            let values = if yes == "Principal" && value.is_object() {
                let entries = value.as_object().expect("principal");
                if entries.is_empty() || entries.keys().any(|k| !matches!(k.as_str(), "AWS" | "Service")) { return Err(invalid()); }
                for (kind, values) in entries {
                    let values = iam_policy::strings(values).map_err(|_| invalid())?;
                    if values.iter().any(|v| if kind == "AWS" { !iam_policy::aws_principal(v) } else {
                        !(v.ends_with(".amazonaws.com") || v.ends_with(".amazonaws.com.cn")) || !v.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-'))
                    }) { return Err(invalid()); }
                }
                entries.values().collect::<Vec<_>>()
            } else {
                if yes == "Principal" && value != "*" { return Err(invalid()); }
                vec![value]
            };
            for value in values {
                let strings = iam_policy::strings(value).map_err(|_| invalid())?;
                if strings.is_empty() || strings.iter().any(|s| s.is_empty()) { return Err(invalid()); }
                if yes == "Action" && (strings.len() > 7 || strings.iter().any(|s| *s != "*" && s.to_ascii_lowercase().strip_prefix("sqs:").is_none_or(str::is_empty))) { return Err(invalid()); }
                if yes == "Principal" { principals += strings.len(); }
            }
        }
        if let Some(condition) = statement.get("Condition") {
            for operands in condition.as_object().ok_or_else(invalid)?.values() {
                let operands = operands.as_object().ok_or_else(invalid)?;
                if operands.is_empty() || operands.values().any(|v| {
                    let scalar = |v: &Value| v.is_string() || v.is_number() || v.is_boolean();
                    !(scalar(v) || v.as_array().is_some_and(|a| !a.is_empty() && a.iter().all(scalar)))
                }) { return Err(invalid()); }
            }
        }
    }
    if principals > 50 { return Err(invalid()); }
    Ok(())
}
