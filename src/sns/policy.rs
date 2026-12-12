//! Validate topic policies before they can replace the current authorization rules.
use super::*;
use crate::iam_policy;

pub(super) fn validate(document: &str, arn: &str) -> Result<(), Error> {
    let invalid = || super::invalid("Invalid SNS topic policy");
    if document.len() > 30 * 1024 { return Err(invalid()); }
    let policy: Value = serde_json::from_str(document).map_err(|_| invalid())?;
    let object = policy.as_object().ok_or_else(invalid)?;
    if object.keys().any(|k| !matches!(k.as_str(),"Version" | "Id" | "Statement"))
        || policy.get("Version").is_some_and(|v| !matches!(v.as_str(),Some("2012-10-17" | "2008-10-17")))
        || policy.get("Id").is_some_and(|v| !v.is_string()) { return Err(invalid()); }
    let statements = iam_policy::statements(&policy).map_err(|_| invalid())?;
    if statements.len() > 100 { return Err(invalid()); }
    let mut labels = BTreeSet::new();
    let mut principals = 0;
    for statement in statements {
        let fields = statement.as_object().ok_or_else(invalid)?;
        if fields.keys().any(|k| !matches!(k.as_str(),"Sid" | "Effect" | "Principal" | "NotPrincipal" | "Action" | "NotAction" | "Resource" | "Condition"))
            || !matches!(statement["Effect"].as_str(),Some("Allow" | "Deny")) { return Err(invalid()); }
        if let Some(label) = statement.get("Sid") {
            if !labels.insert(label.as_str().ok_or_else(invalid)?) { return Err(invalid()); }
        }
        let resources = iam_policy::strings(&statement["Resource"]).map_err(|_| invalid())?;
        if resources != [arn] { return Err(invalid()); }
        let actions = match (statement.get("Action"),statement.get("NotAction")) {
            (Some(value),None) | (None,Some(value)) => iam_policy::strings(value).map_err(|_| invalid())?,
            _ => return Err(invalid()),
        };
        if actions.is_empty() || actions.iter().any(|a| !matches!(a.to_ascii_lowercase().as_str(),
            "*" | "sns:*" | "sns:addpermission" | "sns:deletetopic" | "sns:getdataprotectionpolicy"
            | "sns:gettopicattributes" | "sns:listsubscriptionsbytopic" | "sns:listtagsforresource"
            | "sns:publish" | "sns:putdataprotectionpolicy" | "sns:receive" | "sns:removepermission" | "sns:settopicattributes" | "sns:subscribe")) {
            return Err(invalid());
        }
        let principal = match (statement.get("Principal"),statement.get("NotPrincipal")) {
            (Some(value),None) | (None,Some(value)) => value,
            _ => return Err(invalid()),
        };
        if principal == "*" { principals += 1; }
        else {
            let fields = principal.as_object().filter(|v| !v.is_empty()).ok_or_else(invalid)?;
            for (kind,value) in fields {
                let values = iam_policy::strings(value).map_err(|_| invalid())?;
                if values.is_empty() || values.iter().any(|v| match kind.as_str() {
                    "AWS" => !iam_policy::aws_principal(v),
                    "Service" => !(v.ends_with(".amazonaws.com") || v.ends_with(".amazonaws.com.cn"))
                        || !v.bytes().all(|b| b.is_ascii_alphanumeric() || b".-".contains(&b)),
                    _ => true,
                }) { return Err(invalid()); }
                principals += values.len();
            }
        }
        if let Some(conditions) = statement.get("Condition") {
            for operands in conditions.as_object().ok_or_else(invalid)?.values() {
                let operands = operands.as_object().filter(|v| !v.is_empty()).ok_or_else(invalid)?;
                if operands.values().any(|v| {
                    let scalar = |v: &Value| v.is_string() || v.is_boolean() || v.is_number();
                    !(scalar(v) || v.as_array().is_some_and(|a| !a.is_empty() && a.iter().all(scalar)))
                }) { return Err(invalid()); }
            }
        }
    }
    if principals > 200 { return Err(invalid()); }
    Ok(())
}
