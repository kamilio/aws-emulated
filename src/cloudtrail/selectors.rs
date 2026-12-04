use super::*;
const OPS: [&str; 6] = [
    "Equals",
    "NotEquals",
    "StartsWith",
    "NotStartsWith",
    "EndsWith",
    "NotEndsWith",
];

pub(super) fn parse(input: &Value) -> Result<Value, Error> {
    let basic = input
        .get("EventSelectors")
        .map(|v| {
            v.as_array()
                .ok_or_else(|| invalid("EventSelectors must be an array"))
        })
        .transpose()?;
    let advanced = input
        .get("AdvancedEventSelectors")
        .map(|v| {
            v.as_array()
                .ok_or_else(|| invalid("AdvancedEventSelectors must be an array"))
        })
        .transpose()?;
    if basic.is_some_and(|v| !v.is_empty()) && advanced.is_some_and(|v| !v.is_empty()) {
        return Err(Error::new(
            "InvalidEventSelectorsException",
            "Basic and advanced selectors are mutually exclusive",
        ));
    }
    if let Some(advanced) = advanced.filter(|v| !v.is_empty()) {
        if advanced.len() > 5 {
            return Err(invalid("At most five advanced selectors are allowed"));
        }
        let mut values = 0;
        for selector in advanced {
            if selector
                .get("Name")
                .is_some_and(|v| v.as_str().is_none_or(|s| s.len() > 1000))
            {
                return Err(invalid("Invalid selector Name"));
            }
            let fields = selector["FieldSelectors"]
                .as_array()
                .filter(|v| !v.is_empty())
                .ok_or_else(|| invalid("FieldSelectors cannot be empty"))?;
            for field in fields {
                let name = required(field, "Field")?;
                if !matches!(
                    name,
                    "eventCategory"
                        | "eventSource"
                        | "eventName"
                        | "readOnly"
                        | "eventType"
                        | "userIdentity.arn"
                        | "resources.type"
                        | "resources.ARN"
                ) {
                    return Err(invalid("Unsupported advanced selector field"));
                }
                let mut count = 0;
                for (key, value) in field
                    .as_object()
                    .ok_or_else(|| invalid("Invalid field selector"))?
                {
                    if key == "Field" {
                        continue;
                    }
                    if !OPS.contains(&key.as_str()) {
                        return Err(invalid("Unknown field selector operator"));
                    }
                    let list = control::string_list(value, 500)?;
                    if list.is_empty() || list.iter().any(|v| v.is_empty()) {
                        return Err(invalid("Selector comparisons cannot be empty"));
                    }
                    count += list.len();
                }
                if count == 0 {
                    return Err(invalid("A field selector needs a comparison"));
                }
                values += count;
            }
        }
        if values > 500 {
            return Err(invalid("At most 500 advanced selector values are allowed"));
        }
        return Ok(json!({"AdvancedEventSelectors":advanced}));
    }
    let mut normalized = basic.cloned().unwrap_or_default();
    if normalized.len() > 5 {
        return Err(invalid("At most five event selectors are allowed"));
    }
    let mut resources = 0;
    for selector in &mut normalized {
        if !selector.is_object() {
            return Err(invalid("Invalid event selector"));
        }
        if selector.get("ReadWriteType").is_none() {
            selector["ReadWriteType"] = json!("All");
        }
        if !matches!(
            selector["ReadWriteType"].as_str(),
            Some("All" | "ReadOnly" | "WriteOnly")
        ) {
            return Err(invalid("Invalid ReadWriteType"));
        }
        if selector.get("IncludeManagementEvents").is_none() {
            selector["IncludeManagementEvents"] = json!(true);
        }
        if !selector["IncludeManagementEvents"].is_boolean() {
            return Err(invalid("IncludeManagementEvents must be a boolean"));
        }
        if let Some(excluded) = selector.get("ExcludeManagementEventSources") {
            control::string_list(excluded, 50)?;
        }
        if let Some(data) = selector.get("DataResources") {
            for resource in data
                .as_array()
                .ok_or_else(|| invalid("DataResources must be an array"))?
            {
                required(resource, "Type")?;
                resources += control::string_list(&resource["Values"], 250)?.len();
            }
        }
    }
    if resources > 250 {
        return Err(invalid("At most 250 data resource values are allowed"));
    }
    Ok(json!({"EventSelectors":normalized}))
}
fn matches_value(field: &Value, values: &[String]) -> bool {
    let mut included = false;
    let mut positive = false;
    for op in OPS {
        let Some(expected) = field[op].as_array() else {
            continue;
        };
        let yes = values.iter().any(|value| {
            expected
                .iter()
                .filter_map(Value::as_str)
                .any(|pattern| match op {
                    "Equals" | "NotEquals" => value == pattern,
                    "StartsWith" | "NotStartsWith" => value.starts_with(pattern),
                    _ => value.ends_with(pattern),
                })
        });
        if op.starts_with("Not") {
            if yes {
                return false;
            }
        } else {
            positive = true;
            included |= yes;
        }
    }
    !positive || included
}
pub(super) fn matches(selected: &Value, trail: &Value, event: &Value) -> bool {
    if let Some(advanced) = selected["AdvancedEventSelectors"].as_array() {
        return advanced.iter().any(|selector| {
            selector["FieldSelectors"].as_array().is_some_and(|fields| {
                fields.iter().all(|field| {
                    let name = field["Field"].as_str().unwrap_or_default();
                    let values = if let Some(key) = name.strip_prefix("resources.") {
                        event["resources"]
                            .as_array()
                            .into_iter()
                            .flatten()
                            .filter_map(|r| r[key].as_str().map(str::to_owned))
                            .collect()
                    } else {
                        let value = if name == "userIdentity.arn" {
                            &event["userIdentity"]["arn"]
                        } else {
                            &event[name]
                        };
                        match value {
                            Value::String(v) => vec![v.clone()],
                            Value::Bool(v) => vec![v.to_string()],
                            _ => vec![],
                        }
                    };
                    matches_value(field, &values)
                })
            })
        });
    }
    let Some(basic) = selected["EventSelectors"].as_array() else {
        return false;
    };
    let management = event["eventCategory"] == "Management";
    if basic.is_empty() {
        return management && trail["HasCustomEventSelectors"] != true;
    }
    basic.iter().any(|s| {
        let read = event["readOnly"] == true;
        if (s["ReadWriteType"] == "ReadOnly" && !read)
            || (s["ReadWriteType"] == "WriteOnly" && read)
        {
            return false;
        }
        if management {
            s["IncludeManagementEvents"] != false
                && !s["ExcludeManagementEventSources"]
                    .as_array()
                    .is_some_and(|v| v.contains(&event["eventSource"]))
        } else {
            s["DataResources"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|r| {
                    event["resources"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .any(|actual| {
                            let s3 = r["Type"] == "AWS::S3::Object"
                                && event["eventSource"] == "s3.amazonaws.com"
                                && matches!(
                                    actual["type"].as_str(),
                                    Some("AWS::S3::Object" | "AWS::S3::Bucket")
                                );
                            (s3 || r["Type"] == actual["type"])
                                && r["Values"]
                                    .as_array()
                                    .into_iter()
                                    .flatten()
                                    .filter_map(Value::as_str)
                                    .any(|prefix| {
                                        actual["ARN"].as_str().is_some_and(|arn| {
                                            if s3 {
                                                s3_resource_matches(prefix, arn)
                                            } else {
                                                arn.starts_with(prefix)
                                            }
                                        })
                                    })
                        })
                })
        }
    })
}

// Floci accepts the console's bare S3 ARN and whole-bucket wildcard forms.
// Key prefixes are literal; a bucket name is always matched as a complete name.
fn s3_resource_matches(configured: &str, actual: &str) -> bool {
    let Some((head, resource)) = actual.split_once(":::") else {
        return false;
    };
    if !head.ends_with(":s3") {
        return false;
    }
    if configured == head {
        return true;
    }
    let Some(tail) = configured.strip_prefix(&format!("{head}:::")) else {
        return false;
    };
    if matches!(tail, "" | "/" | "*") {
        return true;
    }
    let (bucket, key) = resource
        .split_once('/')
        .map_or((resource, None), |(b, k)| (b, Some(k)));
    let (wanted, prefix) = tail
        .split_once('/')
        .map_or((tail, None), |(b, k)| (b, Some(k)));
    if wanted != "*" && wanted != bucket {
        return false;
    }
    match prefix {
        None | Some("") => true,
        Some("*" | "*/*") => key.is_some(),
        Some(prefix) => key.is_some_and(|key| key.starts_with(prefix)),
    }
}
