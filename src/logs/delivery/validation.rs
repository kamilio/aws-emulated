use super::*;
const NAME: &str = r"[\w-]*";
const ID: &str = r"^[0-9A-Za-z]+$";
const TAG_KEY: &str = r"^([\p{L}\p{Z}\p{N}_.:/=+\-@]+)$";
const TAG_VALUE: &str = r"^([\p{L}\p{Z}\p{N}_.:/=+\-@]*)$";

fn violation(path: &str, constraint: impl std::fmt::Display) -> Error {
    validation(format!(
        "1 validation error detected: Value at '{path}' failed to satisfy constraint: {constraint}"
    ))
}
fn bounds(path: &str, size: usize, min: usize, max: usize, measure: &str) -> Result<(), Error> {
    if size > max {
        return Err(violation(
            path,
            format!("Member must have {measure} less than or equal to {max}"),
        ));
    }
    if size < min {
        return Err(violation(
            path,
            format!("Member must have {measure} greater than or equal to {min}"),
        ));
    }
    Ok(())
}
fn text(
    value: &Value,
    path: &str,
    min: usize,
    max: usize,
    pattern: Option<&str>,
) -> Result<(), Error> {
    let text = value
        .as_str()
        .ok_or_else(|| violation(path, "Member must be a string"))?;
    bounds(path, text.chars().count(), min, max, "length")?;
    if let Some(pattern) = pattern {
        // Java's vendored \w constraints are ASCII; tag categories remain Unicode.
        let expression = format!("\\A(?:{})\\z", pattern.replace(r"\w", "A-Za-z0-9_"));
        if !regex::Regex::new(&expression)
            .expect("fixed pattern")
            .is_match(text)
        {
            return Err(violation(
                path,
                format!("Member must satisfy regular expression pattern: {pattern}"),
            ));
        }
    }
    Ok(())
}
fn choice(value: &Value, path: &str, values: &[&str]) -> Result<(), Error> {
    text(value, path, 0, usize::MAX, None)?;
    if !values.contains(&value.as_str().expect("string")) {
        return Err(violation(
            path,
            format!(
                "Member must satisfy enum value set: [{}]",
                values.join(", ")
            ),
        ));
    }
    Ok(())
}
fn object<'a>(value: &'a Value, path: &str) -> Result<&'a serde_json::Map<String, Value>, Error> {
    value
        .as_object()
        .ok_or_else(|| violation(path, "Member must be a structure"))
}
fn list<'a>(value: &'a Value, path: &str, min: usize, max: usize) -> Result<&'a Vec<Value>, Error> {
    let items = value
        .as_array()
        .ok_or_else(|| violation(path, "Member must be a list"))?;
    bounds(path, items.len(), min, max, "length")?;
    Ok(items)
}
fn strings(
    value: &Value,
    path: &str,
    min: usize,
    max: usize,
    element_min: usize,
    element_max: usize,
    pattern: Option<&str>,
) -> Result<(), Error> {
    for value in list(value, path, min, max)? {
        if let Err(error) = text(value, path, element_min, element_max, pattern) {
            if element_min == 0 && element_max == usize::MAX && pattern.is_none() {
                return Err(error);
            }
            let mut constraints = Vec::new();
            if element_max != usize::MAX {
                constraints.push(format!(
                    "Member must have length less than or equal to {element_max}"
                ));
            }
            constraints.push(format!(
                "Member must have length greater than or equal to {element_min}"
            ));
            if let Some(pattern) = pattern {
                constraints.push(format!(
                    "Member must satisfy regular expression pattern: {pattern}"
                ));
            }
            return Err(violation(
                path,
                format!(
                    "Member must satisfy constraint: [{}]",
                    constraints.join(", ")
                ),
            ));
        }
    }
    Ok(())
}
pub(super) fn tags(value: &Value) -> Result<(), Error> {
    let tags = value
        .as_object()
        .ok_or_else(|| violation("tags", "Member must be a map"))?;
    bounds("tags", tags.len(), 1, 50, "length")?;
    for (key, value) in tags {
        text(&json!(key), "tags.key", 1, 128, Some(TAG_KEY))?;
        text(value, &format!("tags.{key}"), 0, 256, Some(TAG_VALUE))?;
    }
    Ok(())
}
pub(super) fn tag_keys(value: &Value) -> Result<(), Error> {
    strings(value, "tagKeys", 1, 50, 1, 128, Some(TAG_KEY))
}
pub(super) fn check(action: &str, input: &Value) -> Result<(), Error> {
    let fields = object(input, action)?;
    let required: &[&str] = match action {
        "PutDeliverySource" => &["name", "resourceArn", "logType"],
        "PutDeliveryDestination"
        | "GetDeliverySource"
        | "DeleteDeliverySource"
        | "GetDeliveryDestination"
        | "DeleteDeliveryDestination" => &["name"],
        "PutDeliveryDestinationPolicy" => &["deliveryDestinationName", "deliveryDestinationPolicy"],
        "GetDeliveryDestinationPolicy" | "DeleteDeliveryDestinationPolicy" => &["deliveryDestinationName"],
        "CreateDelivery" => &["deliverySourceName", "deliveryDestinationArn"],
        "GetDelivery" | "UpdateDeliveryConfiguration" | "DeleteDelivery" => &["id"],
        "TagResource" => &["resourceArn", "tags"],
        "UntagResource" => &["resourceArn", "tagKeys"],
        "ListTagsForResource" => &["resourceArn"],
        _ => &[],
    };
    for key in required {
        if input[*key].is_null() {
            return Err(violation(key, "Member must not be null"));
        }
    }
    // Check only members belonging to the operation; AWS ignores unknown members.
    let accepted: &[&str] = match action {
        "PutDeliverySource" => &[
            "name",
            "resourceArn",
            "logType",
            "tags",
            "deliverySourceConfiguration",
        ],
        "PutDeliveryDestination" => &[
            "name",
            "outputFormat",
            "deliveryDestinationConfiguration",
            "deliveryDestinationType",
            "roleArn",
            "tags",
        ],
        "CreateDelivery" => &[
            "deliverySourceName",
            "deliveryDestinationArn",
            "recordFields",
            "fieldDelimiter",
            "s3DeliveryConfiguration",
            "tags",
        ],
        "UpdateDeliveryConfiguration" => &[
            "id",
            "recordFields",
            "fieldDelimiter",
            "s3DeliveryConfiguration",
        ],
        "DescribeConfigurationTemplates" => &[
            "service",
            "logTypes",
            "resourceTypes",
            "deliveryDestinationTypes",
            "nextToken",
            "limit",
        ],
        "DescribeDeliverySources" => &["nextToken", "limit", "resourceArns"],
        "DescribeDeliveryDestinations" => &["nextToken", "limit", "names"],
        "DescribeDeliveries" => &["nextToken", "limit", "deliverySourceNames"],
        _ => required,
    };
    for (key, value) in fields {
        if value.is_null() || !accepted.contains(&key.as_str()) {
            continue;
        }
        match key.as_str() {
            "deliveryDestinationPolicy" => text(value, key, 1, 51200, None)?,
            "name" | "deliverySourceName" | "deliveryDestinationName" => text(value, key, 1, 60, Some(NAME))?,
            "id" => text(value, key, 1, 64, Some(ID))?,
            "resourceArn" | "roleArn" | "deliveryDestinationArn" => {
                text(value, key, 0, usize::MAX, None)?
            }
            "service" => text(value, key, 1, 255, Some(r"[\w_-]*"))?,
            "logTypes" => strings(value, key, 1, 10, 1, 255, Some(r"[\w]*"))?,
            "resourceTypes" => strings(value, key, 1, 10, 1, 255, Some(r"[\w_-]*"))?,
            "deliveryDestinationTypes" => {
                for kind in list(value, key, 1, 4)? {
                    choice(kind, key, &["S3", "CWL", "FH", "XRAY"])?;
                }
            }
            "logType" => text(value, key, 1, 255, Some(r"[\w]*"))?,
            "outputFormat" => choice(value, key, &["json", "plain", "w3c", "raw", "parquet"])?,
            "deliveryDestinationType" => choice(value, key, &["S3", "CWL", "FH", "XRAY"])?,
            "fieldDelimiter" => text(value, key, 0, 5, None)?,
            "tags" => tags(value)?,
            "tagKeys" => tag_keys(value)?,
            "recordFields" => strings(value, key, 0, 128, 1, 64, None)?,
            "names" | "deliverySourceNames" => strings(value, key, 1, 20, 1, 60, Some(NAME))?,
            "resourceArns" => strings(value, key, 1, 20, 0, usize::MAX, None)?,
            "nextToken" => text(value, key, 1, usize::MAX, None)?,
            "limit" => {
                let n = value
                    .as_i64()
                    .filter(|v| i32::try_from(*v).is_ok())
                    .ok_or_else(|| violation(key, "Member must be a integer"))?;
                if n < 1 {
                    return Err(violation(
                        key,
                        "Member must have value greater than or equal to 1",
                    ));
                }
                bounds(key, n as usize, 1, 50, "value")?;
            }
            "deliverySourceConfiguration" => {
                let values = value
                    .as_object()
                    .ok_or_else(|| violation(key, "Member must be a map"))?;
                for (name, value) in values {
                    text(&json!(name), &format!("{key}.key"), 1, 255, None)?;
                    text(value, &format!("{key}.{name}"), 1, 255, None)?;
                }
            }
            "deliveryDestinationConfiguration" => {
                object(value, key)?;
                let path = format!("{key}.destinationResourceArn");
                if value["destinationResourceArn"].is_null() {
                    return Err(violation(&path, "Member must not be null"));
                }
                text(&value["destinationResourceArn"], &path, 0, usize::MAX, None)?;
            }
            "s3DeliveryConfiguration" => {
                object(value, key)?;
                if !value["suffixPath"].is_null() {
                    text(
                        &value["suffixPath"],
                        &format!("{key}.suffixPath"),
                        1,
                        256,
                        None,
                    )?;
                }
                if !value["enableHiveCompatiblePath"].is_null()
                    && !value["enableHiveCompatiblePath"].is_boolean()
                {
                    return Err(violation(
                        &format!("{key}.enableHiveCompatiblePath"),
                        "Member must be a boolean",
                    ));
                }
            }
            _ => {}
        }
    }
    Ok(())
}

pub(super) fn policy(raw: &str) -> Result<(), Error> {
    use crate::iam_policy;
    let invalid = || validation("Invalid delivery destination policy");
    let policy: Value = serde_json::from_str(raw).map_err(|_| invalid())?;
    let statements = iam_policy::statements(&policy).map_err(|_| invalid())?;
    if statements.is_empty() {
        return Err(invalid());
    }
    for statement in statements {
        if !matches!(statement["Effect"].as_str(), Some("Allow" | "Deny"))
            || statement.get("Condition").is_some_and(|v| !v.is_object())
        {
            return Err(invalid());
        }
        for (key, inverse) in [("Principal", "NotPrincipal"), ("Action", "NotAction"), ("Resource", "NotResource")] {
            let value = match (statement.get(key), statement.get(inverse)) {
                (Some(v), None) | (None, Some(v)) => v,
                _ => return Err(invalid()),
            };
            let valid = |v: &Value| iam_policy::strings(v)
                .is_ok_and(|items| !items.is_empty() && items.iter().all(|s| !s.is_empty()));
            if let Some(principals) = value.as_object().filter(|_| key == "Principal") {
                if principals.is_empty() || !principals.values().all(valid) {
                    return Err(invalid());
                }
            } else if !valid(value) {
                return Err(invalid());
            }
        }
    }
    Ok(())
}
