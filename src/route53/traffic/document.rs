use super::*;
fn bad(message: impl Into<String>) -> Error {
    Error::new("InvalidTrafficPolicyDocument", message)
}
/// Compile supported Traffic Flow rules to the same records as manual DNS changes.
pub(super) fn compile(raw: &str, name: &str, ttl: u64) -> Result<Vec<Value>, Error> {
    if raw.is_empty() || raw.len() > 102400 {
        return Err(bad(
            "Traffic policy document must contain 1 to 102400 bytes",
        ));
    }
    let doc: Value = serde_json::from_str(raw).map_err(|_| bad("Invalid traffic policy JSON"))?;
    if doc["AWSPolicyFormatVersion"] != "2015-10-01" {
        return Err(bad("AWSPolicyFormatVersion must be 2015-10-01"));
    }
    if doc.as_object().is_none_or(|v| {
        v.keys().any(|k| {
            !matches!(
                k.as_str(),
                "AWSPolicyFormatVersion"
                    | "RecordType"
                    | "Endpoints"
                    | "Rules"
                    | "StartEndpoint"
                    | "StartRule"
            )
        })
    }) {
        return Err(bad("Unknown traffic policy field"));
    }
    let kind = required(&doc, "RecordType")?;
    if !matches!(kind, "A" | "AAAA" | "CNAME") {
        return Err(Error::unsupported(
            "Traffic Flow record type; A, AAAA and CNAME are supported",
        ));
    }
    let endpoints = doc["Endpoints"]
        .as_object()
        .filter(|v| !v.is_empty() && v.len() <= 1000)
        .ok_or_else(|| bad("Endpoints requires 1 to 1000 named endpoints"))?;
    let mut compiled = BTreeMap::new();
    for (id, endpoint) in endpoints {
        if id.is_empty() || id.len() > 128 {
            return Err(bad("Invalid endpoint ID"));
        }
        if endpoint["Type"] != "value" {
            return Err(Error::unsupported(
                "Traffic Flow endpoint type; literal values are supported",
            ));
        }
        if endpoint
            .as_object()
            .is_none_or(|v| v.keys().any(|k| !matches!(k.as_str(), "Type" | "Value")))
        {
            return Err(Error::unsupported("Traffic Flow endpoint options"));
        }
        let zone = name
            .split_once('.')
            .map(|(_, zone)| zone)
            .filter(|zone| !zone.is_empty())
            .unwrap_or(name);
        let record=control::canonical_record(&json!({"Name":name,"Type":kind,"TTL":ttl,"ResourceRecords":[{"Value":required(endpoint,"Value")?}]}),zone).map_err(|e|bad(e.message))?;
        compiled.insert(id.clone(), record);
    }
    let rules = doc
        .get("Rules")
        .map(|v| v.as_object().ok_or_else(|| bad("Rules must be an object")))
        .transpose()?;
    for (_, rule) in rules.into_iter().flatten() {
        if rule["RuleType"] != "weighted" {
            return Err(Error::unsupported(
                "Traffic Flow rule type; flat weighted routing is supported",
            ));
        }
        if rule.as_object().is_none_or(|v| {
            v.keys()
                .any(|k| !matches!(k.as_str(), "RuleType" | "Items"))
        }) {
            return Err(Error::unsupported("Traffic Flow rule options"));
        }
        let items = rule["Items"]
            .as_array()
            .filter(|v| (1..=100).contains(&v.len()))
            .ok_or_else(|| bad("Weighted rules require 1 to 100 items"))?;
        for item in items {
            if item.get("RuleReference").is_some() {
                return Err(Error::unsupported("Nested Traffic Flow rules"));
            }
            if item.get("HealthCheck").is_some() || item["EvaluateTargetHealth"] == true {
                return Err(Error::unsupported("Traffic Flow health evaluation"));
            }
            if item.as_object().is_none_or(|v| {
                v.keys().any(|k| {
                    !matches!(
                        k.as_str(),
                        "EndpointReference" | "Weight" | "EvaluateTargetHealth"
                    )
                })
            }) {
                return Err(Error::unsupported("Traffic Flow weighted item options"));
            }
            if item
                .get("EvaluateTargetHealth")
                .is_some_and(|v| !v.is_boolean())
            {
                return Err(bad("EvaluateTargetHealth must be boolean"));
            }
            if item["Weight"].as_u64().is_none_or(|v| v > 255) {
                return Err(bad("Weight must be an integer between 0 and 255"));
            }
            if !compiled.contains_key(required(item, "EndpointReference")?) {
                return Err(bad("Unknown endpoint reference"));
            }
        }
    }
    match (doc.get("StartEndpoint"), doc.get("StartRule")) {
        (Some(endpoint), None) => Ok(vec![
            compiled
                .get(
                    endpoint
                        .as_str()
                        .ok_or_else(|| bad("Invalid StartEndpoint"))?,
                )
                .ok_or_else(|| bad("Unknown StartEndpoint"))?
                .clone(),
        ]),
        (None, Some(rule)) => {
            let rule = rules
                .and_then(|r| r.get(rule.as_str()?))
                .ok_or_else(|| bad("Unknown StartRule"))?;
            rule["Items"]
                .as_array()
                .unwrap()
                .iter()
                .enumerate()
                .map(|(i, item)| {
                    let mut record = compiled[required(item, "EndpointReference")?].clone();
                    record["SetIdentifier"] = json!(format!("traffic-{i}"));
                    record["Weight"] = item["Weight"].clone();
                    Ok(record)
                })
                .collect()
        }
        _ => Err(bad("Specify exactly one StartEndpoint or StartRule")),
    }
}
