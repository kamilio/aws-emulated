use super::*;
fn bad(message: impl Into<String>) -> Error {
    Error::new("InvalidTrafficPolicyDocument", message)
}
/// Compile supported Traffic Flow rules to the same records as manual DNS changes.
pub(super) fn compile(
    raw: &str,
    name: &str,
    ttl: u64,
    zone_id: &str,
    zone: &str,
) -> Result<Vec<Value>, Error> {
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
        if endpoint
            .as_object()
            .is_none_or(|v| v.keys().any(|k| !matches!(k.as_str(), "Type" | "Value")))
        {
            return Err(Error::unsupported("Traffic Flow endpoint options"));
        }
        let value = required(endpoint, "Value").map_err(|e| bad(e.message))?;
        let input = match endpoint["Type"].as_str() {
            Some("value") => {
                json!({"Name":name,"Type":kind,"TTL":ttl,"ResourceRecords":[{"Value":value}]})
            }
            Some("cloudfront") => json!({"Name":name,"Type":kind,"AliasTarget":{
                "HostedZoneId":CLOUDFRONT_ZONE,"DNSName":value,"EvaluateTargetHealth":false}}),
            _ => return Err(Error::unsupported("Traffic Flow endpoint type")),
        };
        let record = control::canonical_record(&input, zone).map_err(|e| bad(e.message))?;
        compiled.insert(id.clone(), record);
    }
    let rules = doc
        .get("Rules")
        .map(|v| v.as_object().ok_or_else(|| bad("Rules must be an object")))
        .transpose()?;
    let mut graph = BTreeMap::new();
    for (id, rule) in rules.into_iter().flatten() {
        if id.is_empty() || id.len() > 128 {
            return Err(bad("Invalid rule ID"));
        }
        let mut rows = Vec::new();
        let policy = rule["RuleType"]
            .as_str()
            .ok_or_else(|| bad("Missing RuleType"))?;
        let fields: &[&str] = match policy {
            "latency" => &["RuleType", "Regions"],
            "geo" => &["RuleType", "Locations"],
            "geoproximity" => &["RuleType", "GeoproximityLocations"],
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
            rule[match policy {
                "latency" => "Regions",
                "geo" => "Locations",
                "geoproximity" => "GeoproximityLocations",
                _ => "Items",
            }]
            .as_array()
            .filter(|items| (1..=100).contains(&items.len()))
            .ok_or_else(|| bad("Rules require 1 to 100 items"))?
            .iter()
            .collect()
        };
        let mut regions = std::collections::BTreeSet::new();
        for (i, item) in items.into_iter().enumerate() {
            if item.as_object().is_none_or(|v| {
                v.keys().any(|k| match k.as_str() {
                    "EndpointReference" | "HealthCheck" => false,
                    "RuleReference" => policy == "multivalue",
                    "Region" => {
                        policy != "latency"
                            && !(policy == "geoproximity"
                                && doc["AWSPolicyFormatVersion"] == "2015-10-01")
                    }
                    "Latitude" | "Longitude" => {
                        policy != "geoproximity" || doc["AWSPolicyFormatVersion"] != "2015-10-01"
                    }
                    "Location" => {
                        policy != "geoproximity" || doc["AWSPolicyFormatVersion"] != "2023-05-09"
                    }
                    "Continent" | "Country" | "Subdivision" | "IsDefault" => policy != "geo",
                    "Bias" => policy != "geoproximity",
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
            let mut record = match (item.get("EndpointReference"), item.get("RuleReference")) {
                (Some(endpoint), None) => endpoint
                    .as_str()
                    .and_then(|key| compiled.get(key))
                    .ok_or_else(|| bad("Unknown endpoint reference"))?
                    .clone(),
                (None, Some(child)) => {
                    let child = child
                        .as_str()
                        .ok_or_else(|| bad("Invalid rule reference"))?;
                    // Resolve rule IDs to managed DNS names after checking the whole graph.
                    json!({"Type":kind,"RuleReference":child,"AliasTarget":{"HostedZoneId":zone_id,
                        "EvaluateTargetHealth":item["EvaluateTargetHealth"].as_bool().unwrap_or(policy == "failover")}})
                }
                _ => {
                    return Err(bad(
                        "Specify exactly one EndpointReference or RuleReference",
                    ));
                }
            };
            if record["AliasTarget"]["HostedZoneId"] == CLOUDFRONT_ZONE
                && (policy != "weighted" || item["EvaluateTargetHealth"] == true)
            {
                return Err(bad(
                    "CloudFront endpoints require weighted routing without target health",
                ));
            }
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
                "latency" => {
                    let region = text(item, "Region");
                    if region_center(region).is_none() || !regions.insert(region) {
                        return Err(bad("Latency destinations require distinct AWS regions"));
                    }
                    record["Region"] = json!(region);
                }
                "geo" => {
                    let mut location = json!({});
                    for (field, code) in [
                        ("Continent", "ContinentCode"),
                        ("Country", "CountryCode"),
                        ("Subdivision", "SubdivisionCode"),
                    ] {
                        if let Some(value) = item.get(field) {
                            location[code] = value.clone();
                        }
                    }
                    if item.get("IsDefault").is_some_and(|v| !v.is_boolean()) {
                        return Err(bad("IsDefault must be boolean"));
                    }
                    if item["IsDefault"] == true {
                        if location != json!({}) && location != json!({"CountryCode":"*"}) {
                            return Err(bad("Default location cannot specify a geographic location"));
                        }
                        location = json!({"CountryCode":"*"});
                    }
                    let location = geo::canonical(&location).map_err(|e| bad(e.message))?;
                    if rows.iter().any(|row: &Value| row["GeoLocation"] == location) {
                        return Err(bad("Geolocation destinations require distinct locations"));
                    }
                    record["GeoLocation"] = location;
                }
                "multivalue" => record["MultiValueAnswer"] = json!(true),
                "geoproximity" => {
                    let location =
                        proximity_location(item, doc["AWSPolicyFormatVersion"] == "2023-05-09")?;
                    if rows.iter().any(|row: &Value| {
                        proximity::same_location(&row["GeoProximityLocation"], &location)
                    }) {
                        return Err(bad("Geoproximity destinations require distinct locations"));
                    }
                    record["GeoProximityLocation"] = location;
                }
                _ => {
                    if item["Weight"].as_u64().is_none_or(|v| v > 255) {
                        return Err(bad("Weight must be an integer between 0 and 255"));
                    }
                    record["Weight"] = item["Weight"].clone();
                }
            }
            rows.push(record);
        }
        graph.insert(id.as_str(), rows);
    }
    let mut heights = BTreeMap::new();
    for id in graph.keys() {
        height(id, &graph, &mut heights, 0)?;
    }
    let start = match (doc.get("StartEndpoint"), doc.get("StartRule")) {
        (Some(endpoint), None) => {
            return Ok(vec![
                endpoint
                    .as_str()
                    .and_then(|key| compiled.remove(key))
                    .ok_or_else(|| bad("Unknown StartEndpoint"))?,
            ]);
        }
        (None, Some(rule)) => rule.as_str().ok_or_else(|| bad("Invalid StartRule"))?,
        _ => return Err(bad("Specify exactly one StartEndpoint or StartRule")),
    };
    // Materialize each reachable rule once, even when several branches share it.
    let mut names = BTreeMap::from([(start.to_owned(), name.to_owned())]);
    let mut remaining = vec![start.to_owned()];
    let mut result = Vec::new();
    while let Some(id) = remaining.pop() {
        let rows = graph
            .remove(id.as_str())
            .ok_or_else(|| bad("Unknown StartRule"))?;
        for mut row in rows {
            row["Name"] = json!(names[&id]);
            if let Some(child) = row.as_object_mut().and_then(|r| r.remove("RuleReference")) {
                let child = child
                    .as_str()
                    .ok_or_else(|| bad("Invalid rule reference"))?
                    .to_owned();
                let owner = names.entry(child.clone()).or_insert_with(|| {
                    remaining.push(child);
                    format!("traffic-{}.{}", uuid::Uuid::new_v4().simple(), zone)
                });
                row["AliasTarget"]["DNSName"] = json!(owner);
            }
            result.push(row);
        }
    }
    Ok(result)
}

fn proximity_location(item: &Value, modern: bool) -> Result<Value, Error> {
    let mut location = json!({});
    if modern {
        let source = &item["Location"];
        let fields: &[&str] = match source["Type"].as_str() {
            Some("Region" | "LocalZone") => &["Type", "LocationName"],
            Some("Coordinate") => &["Type", "Latitude", "Longitude"],
            _ => return Err(bad("Invalid geoproximity Location Type")),
        };
        if source
            .as_object()
            .is_none_or(|v| v.keys().any(|k| !fields.contains(&k.as_str())))
        {
            return Err(bad("Invalid geoproximity Location fields"));
        }
        if source["Type"] == "Coordinate" {
            location["Coordinates"] =
                json!({"Latitude":source["Latitude"],"Longitude":source["Longitude"]});
        } else {
            let name = source["LocationName"]
                .as_str()
                .and_then(|v| v.strip_prefix("aws:route53:"))
                .ok_or_else(|| bad("LocationName must start with aws:route53:"))?;
            if source["Type"] == "Region" {
                location["AWSRegion"] = json!(name);
            } else {
                let group = match name {
                    "us-east-1-atl-2b" | "us-west-2-lax-1b" => &name[..name.len() - 1],
                    _ => name
                        .strip_suffix('a')
                        .ok_or_else(|| bad("Invalid LocalZone LocationName"))?,
                };
                location["LocalZoneGroup"] = json!(group);
            }
        }
    } else {
        if let Some(region) = item.get("Region") {
            let region = region
                .as_str()
                .and_then(|v| v.strip_prefix("aws:route53:"))
                .ok_or_else(|| bad("Region must start with aws:route53:"))?;
            location["AWSRegion"] = json!(region);
        }
        if item.get("Latitude").is_some() || item.get("Longitude").is_some() {
            location["Coordinates"] =
                json!({"Latitude":item["Latitude"],"Longitude":item["Longitude"]});
        }
    }
    if let Some(bias) = item.get("Bias") {
        location["Bias"] = bias.clone();
    }
    proximity::canonical(&location).map_err(|e| bad(e.message))
}

// Bound both traversal and the longest path through shared subgraphs to the DNS alias limit.
fn height<'a>(
    id: &str,
    graph: &BTreeMap<&'a str, Vec<Value>>,
    heights: &mut BTreeMap<&'a str, Option<usize>>,
    depth: usize,
) -> Result<usize, Error> {
    if depth > 16 {
        return Err(bad("Traffic rule chain exceeds 16 links"));
    }
    if let Some(value) = heights.get(id) {
        return value.ok_or_else(|| bad("Cyclic rule reference"));
    }
    let (&id, rows) = graph
        .get_key_value(id)
        .ok_or_else(|| bad("Unknown rule reference"))?;
    heights.insert(id, None);
    let mut longest = 0;
    for row in rows {
        if let Some(child) = row["RuleReference"].as_str() {
            longest = longest.max(1 + height(child, graph, heights, depth + 1)?);
        }
    }
    if longest > 16 {
        return Err(bad("Traffic rule chain exceeds 16 links"));
    }
    heights.insert(id, Some(longest));
    Ok(longest)
}
