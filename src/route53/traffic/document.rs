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
    if !matches!(
        doc["AWSPolicyFormatVersion"].as_str(),
        Some("2015-10-01" | "2023-05-09")
    ) {
        return Err(bad("Unsupported AWSPolicyFormatVersion"));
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
    let mut result = match (doc.get("StartEndpoint"), doc.get("StartRule")) {
        (Some(endpoint), None) => Some(vec![
            compiled
                .get(
                    endpoint
                        .as_str()
                        .ok_or_else(|| bad("Invalid StartEndpoint"))?,
                )
                .ok_or_else(|| bad("Unknown StartEndpoint"))?
                .clone(),
        ]),
        (None, Some(_)) => None,
        _ => return Err(bad("Specify exactly one StartEndpoint or StartRule")),
    };
    for (id, rule) in rules.into_iter().flatten() {
        let policy = rule["RuleType"]
            .as_str()
            .ok_or_else(|| bad("Missing RuleType"))?;
        let fields: &[&str] = match policy {
            "failover" => &["RuleType", "Primary", "Secondary"],
            "multivalue" if kind == "CNAME" => {
                return Err(bad("Multivalue CNAME is not supported"));
            }
            "weighted" | "multivalue" => &["RuleType", "Items"],
            _ => return Err(Error::unsupported("Traffic Flow rule type")),
        };
        if rule
            .as_object()
            .is_none_or(|v| v.keys().any(|k| !fields.contains(&k.as_str())))
        {
            return Err(bad("Invalid fields for traffic rule"));
        }
        let items: Vec<_> = if policy == "failover" {
            vec![&rule["Primary"], &rule["Secondary"]]
        } else {
            rule["Items"]
                .as_array()
                .filter(|items| (1..=100).contains(&items.len()))
                .ok_or_else(|| bad("Rules require 1 to 100 items"))?
                .iter()
                .collect()
        };
        for (i, item) in items.into_iter().enumerate() {
            if item.get("RuleReference").is_some() {
                return Err(Error::unsupported("Nested Traffic Flow rules"));
            }
            if item.as_object().is_none_or(|v| {
                v.keys().any(|k| match k.as_str() {
                    "EndpointReference" | "HealthCheck" => false,
                    "Weight" => policy != "weighted",
                    "EvaluateTargetHealth" => policy == "multivalue",
                    _ => true,
                })
            }) {
                return Err(bad("Invalid traffic rule item"));
            }
            if item
                .get("EvaluateTargetHealth")
                .is_some_and(|v| !v.is_boolean())
            {
                return Err(bad("EvaluateTargetHealth must be boolean"));
            }
            let endpoint = item["EndpointReference"]
                .as_str()
                .and_then(|key| compiled.get(key))
                .ok_or_else(|| bad("Unknown endpoint reference"))?;
            let mut record = endpoint.clone();
            record["SetIdentifier"] = json!(format!("traffic-{i}"));
            if let Some(check) = item.get("HealthCheck") {
                record["HealthCheckId"] = json!(
                    check
                        .as_str()
                        .filter(|id| !id.is_empty() && id.len() <= 64)
                        .ok_or_else(|| bad("Invalid HealthCheck"))?
                );
            }
            match policy {
                "failover" => {
                    record["Failover"] = json!(if i == 0 { "PRIMARY" } else { "SECONDARY" })
                }
                "multivalue" => record["MultiValueAnswer"] = json!(true),
                _ => {
                    if item["Weight"].as_u64().is_none_or(|v| v > 255) {
                        return Err(bad("Weight must be an integer between 0 and 255"));
                    }
                    record["Weight"] = item["Weight"].clone();
                }
            }
            if doc["StartRule"] == *id {
                result.get_or_insert_with(Vec::new).push(record);
            }
        }
    }
    result.ok_or_else(|| bad("Unknown StartRule"))
}
