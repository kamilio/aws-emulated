use super::*;
fn missing(code: &str, message: &str) -> Error {
    let mut e = Error::new(code, message);
    e.status = StatusCode::NOT_FOUND;
    e
}
pub(super) fn sort_name(name: &str) -> String {
    name.trim_end_matches('.')
        .split('.')
        .rev()
        .collect::<Vec<_>>()
        .join(".")
        + "."
}
fn set_tier(zone: &mut Value, tier: &str) -> Result<(), Error> {
    let history = match tier {
        "ADVANCED" => json!({"Status":"ENABLED","RetentionStartsAt":chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis,true)}),
        "STANDARD" => json!({"Status":"DISABLED"}),
        _ => return Err(invalid("Invalid HostedZoneTier")),
    };
    zone["Config"]["HostedZoneTier"] = json!(tier);
    zone["Features"]["ChangeHistory"] = history;
    Ok(())
}

fn zone_view(db: &Connection, zone: &Value) -> Result<Value, Error> {
    let mut zone = zone.clone();
    if zone["Config"].get("HostedZoneTier").is_none() {
        set_tier(&mut zone,"STANDARD")?;
    }
    if zone["Features"].get("ChangeGuardrails").is_none() {
        guardrails::configure(&mut zone, &Value::Null)?;
    }
    if zone["Config"]["PrivateZone"] == true
        && zone["Features"].get("PublicDNSFallbackStatus").is_none()
    {
        zone["Features"]["PublicDNSFallbackStatus"] = json!("DISABLED");
    }
    if let Some(start) = zone["Features"]["ChangeHistory"]["RetentionStartsAt"].as_str() {
        let cutoff = (chrono::Utc::now() - chrono::Duration::days(365)).to_rfc3339_opts(chrono::SecondsFormat::Millis,true);
        if start < cutoff.as_str() {
            zone["Features"]["ChangeHistory"]["RetentionStartsAt"] = json!(cutoff);
        }
    }
    zone["ResourceRecordSetCount"] = json!(delegation::record_count(db, required(&zone, "Id")?)?);
    Ok(zone)
}
fn zones(db: &Connection, ctx: &Context) -> Result<Vec<(Value, Value)>, Error> {
    let mut stmt =
        db.prepare("SELECT document,internal FROM route53_zones WHERE account=?1 ORDER BY id")?;
    stmt.query_map([&ctx.account], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
    })?
    .map(|v| {
        let (a, b) = v?;
        Ok((serde_json::from_str(&a)?, serde_json::from_str(&b)?))
    })
    .collect()
}
pub(super) fn vpc_reference(input: &Value) -> Result<Value, Error> {
    Ok(json!({"VPCId":required(input,"VPCId")?,"VPCRegion":required(input,"VPCRegion")?}))
}
pub(super) fn local_vpc(db: &Connection, ctx: &Context, input: &Value) -> Result<bool, Error> {
    let vpc = required(input, "VPCId")?;
    let region = required(input, "VPCRegion")?;
    let exists: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='ec2_resources' AND type='table')",
        [],
        |r| r.get(0),
    )?;
    Ok(exists && db.query_row("SELECT EXISTS(SELECT 1 FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='vpc' AND id=?3)",params![ctx.account,region,vpc],|r|r.get::<_,bool>(0))?)
}
fn vpc(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    validated: Option<&Value>,
) -> Result<Value, Error> {
    let reference = vpc_reference(input)?;
    if validated != Some(&reference) && !local_vpc(db, ctx, &reference)? {
        return Err(Error::new(
            "InvalidVPCId",
            "The VPC does not exist in this account and region",
        ));
    }
    Ok(reference)
}
// Association requests can come from the VPC owner, unlike ordinary zone operations.
pub(super) fn association_zone(db: &Connection, identifier: &str) -> Result<(Value, Value, String), Error> {
    let (zone, private, owner) = db.query_row("SELECT document,internal,account FROM route53_zones WHERE id=?1",
        [identifier], |r| Ok((r.get::<_,String>(0)?, r.get::<_,String>(1)?, r.get::<_,String>(2)?)))
        .optional()?.ok_or_else(|| missing("NoSuchHostedZone","Hosted zone does not exist"))?;
    Ok((serde_json::from_str(&zone)?, serde_json::from_str(&private)?, owner))
}

fn associate_conflict(
    db: &Connection,
    ctx: &Context,
    name: &str,
    vpc: &Value,
    except: &str,
) -> Result<(), Error> {
    if db.query_row("SELECT EXISTS(SELECT 1 FROM route53_vpc_zones
        WHERE account=?1 AND region=?2 AND vpc=?3 AND name=?4 AND zone!=?5)",
        params![ctx.account,text(vpc,"VPCRegion"),text(vpc,"VPCId"),name,id(except)], |r| r.get::<_,bool>(0))? {
        return Err(Error::new("ConflictingDomainExists","VPC is associated with another hosted zone of this name"));
    }
    Ok(())
}
pub(crate) fn canonical_record(input: &Value, zone: &str) -> Result<Value, Error> {
    let fail = |message: &str| Error::new("InvalidChangeBatch", message);
    let name = dns_name(required(input, "Name")?).map_err(|_| fail("Invalid record name"))?;
    if name != zone && !name.ends_with(&format!(".{zone}")) {
        return Err(fail("Record name is outside the hosted zone"));
    }
    let kind = required(input, "Type")?;
    if ![
        "A", "AAAA", "CNAME", "NS", "SOA", "MX", "TXT", "PTR", "SRV", "CAA", "NAPTR", "TLSA",
        "SSHFP", "SVCB", "HTTPS", "DS",
    ]
    .contains(&kind)
    {
        return Err(fail("Unsupported record type"));
    }
    let multivalue = boolean(input, "MultiValueAnswer", false)?;
    if input.get("GeoLocation").is_some()
        && (matches!(kind, "NS" | "SOA")
            || ["Weight", "Failover", "CidrRoutingConfig", "GeoProximityLocation", "Region"]
                .iter().any(|key| input.get(*key).is_some()))
    {
        return Err(fail("Invalid geolocation routing combination"));
    }
    if input.get("GeoProximityLocation").is_some()
        && (matches!(kind, "NS" | "SOA")
            || ["Weight", "Failover", "CidrRoutingConfig", "GeoLocation", "Region"]
                .iter().any(|key| input.get(*key).is_some()))
    {
        return Err(fail("Invalid geoproximity routing combination"));
    }
    if input.get("Region").is_some()
        && (matches!(kind, "NS" | "SOA")
            || ["Weight", "Failover", "CidrRoutingConfig", "GeoLocation", "GeoProximityLocation"]
                .iter()
                .any(|key| input.get(*key).is_some()))
    {
        return Err(fail("Invalid latency routing combination"));
    }
    if multivalue
        && (matches!(kind, "CNAME" | "NS" | "SOA")
            || ["Weight", "Failover", "CidrRoutingConfig", "AliasTarget", "Region",
                "GeoLocation", "GeoProximityLocation"]
                .iter()
                .any(|key| input.get(*key).is_some()))
    {
        return Err(fail("Invalid multivalue routing combination"));
    }
    for key in input
        .as_object()
        .ok_or_else(|| fail("Invalid record"))?
        .keys()
    {
        if ![
            "Name",
            "Type",
            "TTL",
            "ResourceRecords",
            "AliasTarget",
            "MultiValueAnswer",
            "CidrRoutingConfig",
            "SetIdentifier",
            "Weight",
            "Failover",
            "Region",
            "HealthCheckId",
            "GeoProximityLocation",
            "GeoLocation",
        ]
        .contains(&key.as_str())
        {
            return Err(Error::unsupported(&format!("Route 53 record field {key}")));
        }
    }
    let mut doc = json!({"Name":name,"Type":kind});
    if multivalue {
        let identifier = input["SetIdentifier"]
            .as_str()
            .filter(|v| !v.is_empty() && v.chars().count() <= 128)
            .ok_or_else(|| {
                fail("Multivalue records require a SetIdentifier of 1 to 128 characters")
            })?;
        doc["SetIdentifier"] = json!(identifier);
        doc["MultiValueAnswer"] = json!(true);
    } else if let Some(location) = input.get("GeoLocation") {
        let identifier = input["SetIdentifier"]
            .as_str()
            .filter(|v| !v.is_empty() && v.chars().count() <= 128)
            .ok_or_else(|| fail("Geolocation records require a SetIdentifier of 1 to 128 characters"))?;
        doc["SetIdentifier"] = json!(identifier);
        doc["GeoLocation"] = geo::canonical(location)?;
    } else if let Some(location) = input.get("GeoProximityLocation") {
        let identifier = input["SetIdentifier"]
            .as_str()
            .filter(|v| !v.is_empty() && v.chars().count() <= 128)
            .ok_or_else(|| fail("Geoproximity records require a SetIdentifier of 1 to 128 characters"))?;
        doc["SetIdentifier"] = json!(identifier);
        doc["GeoProximityLocation"] = proximity::canonical(location)?;
    } else if let Some(config) = input.get("CidrRoutingConfig") {
        if input.get("Weight").is_some()
            || input.get("Failover").is_some()
            || matches!(kind, "NS" | "SOA")
        {
            return Err(fail("Invalid IP-based routing combination"));
        }
        let identifier = text(input, "SetIdentifier");
        if identifier.is_empty() || identifier.chars().count() > 128 {
            return Err(fail("IP-based records require a SetIdentifier of 1 to 128 characters"));
        }
        doc["SetIdentifier"] = json!(identifier);
        doc["CidrRoutingConfig"] = json!({"CollectionId":required(config,"CollectionId")?,
            "LocationName":required(config,"LocationName")?});
    } else if let Some(role) = input.get("Failover") {
        if input.get("Weight").is_some() || matches!(kind, "NS" | "SOA") {
            return Err(fail("Invalid failover routing combination"));
        }
        let role = role
            .as_str()
            .filter(|v| matches!(*v, "PRIMARY" | "SECONDARY"))
            .ok_or_else(|| fail("Failover must be PRIMARY or SECONDARY"))?;
        let identifier = input["SetIdentifier"]
            .as_str()
            .filter(|v| !v.is_empty() && v.chars().count() <= 128)
            .ok_or_else(|| {
                fail("Failover records require a SetIdentifier of 1 to 128 characters")
            })?;
        doc["SetIdentifier"] = json!(identifier);
        doc["Failover"] = json!(role);
    } else if let Some(region) = input.get("Region") {
        let region = region
            .as_str()
            .filter(|region| super::region_center(region).is_some())
            .ok_or_else(|| fail("Invalid latency routing region"))?;
        let identifier = input["SetIdentifier"]
            .as_str()
            .filter(|v| !v.is_empty() && v.chars().count() <= 128)
            .ok_or_else(|| {
                fail("Latency records require a SetIdentifier of 1 to 128 characters")
            })?;
        doc["SetIdentifier"] = json!(identifier);
        doc["Region"] = json!(region);
    } else if input.get("SetIdentifier").is_some() || input.get("Weight").is_some() {
        let identifier = input["SetIdentifier"]
            .as_str()
            .filter(|v| !v.is_empty() && v.chars().count() <= 128)
            .ok_or_else(|| {
                fail("Weighted records require a SetIdentifier of 1 to 128 characters")
            })?;
        if input.get("Weight").is_none() {
            return Err(fail("Weight is required with SetIdentifier"));
        }
        if matches!(kind, "NS" | "SOA") {
            return Err(fail("Weighted routing is not supported for NS or SOA"));
        }
        doc["SetIdentifier"] = json!(identifier);
        doc["Weight"] = json!(
            integer(input, "Weight", 0, 255)
                .map_err(|_| fail("Weight must be an integer between 0 and 255"))?
        );
    }
    if let Some(check) = input.get("HealthCheckId") {
        if matches!(kind, "NS" | "SOA") || doc.get("CidrRoutingConfig").is_some() {
            return Err(Error::unsupported(
                "Route 53 health checks on NS, SOA or IP-based records",
            ));
        }
        let identifier = check
            .as_str()
            .filter(|v| !v.is_empty() && v.len() <= 64)
            .ok_or_else(|| fail("HealthCheckId must contain 1 to 64 characters"))?;
        doc["HealthCheckId"] = json!(identifier);
    }
    if input.get("AliasTarget").is_some() {
        if input.get("TTL").is_some() || input.get("ResourceRecords").is_some() {
            return Err(fail("Alias records cannot include TTL or resource values"));
        }
        if !["A", "AAAA", "CNAME"].contains(&kind) {
            return Err(Error::unsupported("Route 53 aliases other than A, AAAA and CNAME"));
        }
        if kind == "CNAME" && name == zone {
            return Err(fail("A CNAME cannot replace the zone apex"));
        }
        let target = &input["AliasTarget"];
        let target_name = required(target, "DNSName")?;
        let target_name = if target_name.is_ascii() {
            dns_name(target_name)?
        } else {
            // DNS comparison folds ASCII only; IDNA conversion would merge distinct aliases.
            Name::from_labels(
                target_name
                    .trim_end_matches('.')
                    .split('.')
                    .map(str::as_bytes),
            )
            .map_err(|_| fail("Invalid alias DNS name"))?;
            format!(
                "{}.",
                target_name.trim_end_matches('.').to_ascii_lowercase()
            )
        };
        let target_zone = id(required(target, "HostedZoneId")?);
        let evaluate = boolean(target, "EvaluateTargetHealth", false)?;
        if target_zone == CLOUDFRONT_ZONE {
            let distribution = target_name.strip_suffix(".cloudfront.net.");
            if kind == "CNAME" || evaluate
                || distribution.is_none_or(|d| d.is_empty() || !d.bytes().all(|b| b.is_ascii_alphanumeric()))
            {
                return Err(fail("CloudFront requires a distribution domain and A or AAAA alias without target health"));
            }
        }
        doc["AliasTarget"] = json!({"DNSName":target_name,"HostedZoneId":target_zone,"EvaluateTargetHealth":evaluate});
    } else {
        if input.get("TTL").is_none() {
            return Err(fail("TTL is required"));
        }
        doc["TTL"] = json!(integer(input, "TTL", 0, 2147483647)?);
        let values = input["ResourceRecords"]
            .as_array()
            .filter(|v| !v.is_empty() && v.len() <= 1000)
            .ok_or_else(|| fail("ResourceRecords must contain 1 to 1000 values"))?;
        if input.get("Region").is_some() && values.len() != 1 {
            return Err(fail("Latency records require exactly one resource value"));
        }
        if input.get("Weight").is_some() && values.len() != 1 {
            return Err(fail("Weighted records require exactly one resource value"));
        }
        if multivalue && values.len() != 1 {
            return Err(fail("Multivalue records require exactly one resource value"));
        }
        if (kind == "CNAME" || kind == "SOA") && values.len() != 1 {
            return Err(fail("CNAME and SOA require exactly one value"));
        }
        if kind == "CNAME" && name == zone {
            return Err(fail("A CNAME cannot replace the zone apex"));
        }
        if kind == "SOA" && name != zone {
            return Err(fail("SOA is allowed only at the zone apex"));
        }
        let mut records = vec![];
        let mut normalized = std::collections::BTreeSet::new();
        for value in values {
            let value = required(value, "Value")?;
            let data = RData::try_from_str(
                RecordType::from_str(kind).map_err(|_| fail("Invalid record type"))?,
                value,
            )
            .map_err(|_| {
                if kind == "NS" && guardrails::route53_server(&value.to_ascii_lowercase()) {
                    fail(&format!("NS_FORMAT_CHECK: {name} requires one valid name server per value"))
                } else {
                    fail("Invalid resource record value")
                }
            })?;
            let canonical = match kind {
                "CNAME" | "NS" | "PTR" | "MX" | "SRV" | "SOA" => {
                    data.to_string().to_ascii_lowercase()
                }
                _ => data.to_string(),
            };
            if !normalized.insert(canonical) {
                return Err(fail("Duplicate resource record value"));
            }
            records.push(json!({"Value":value}));
        }
        doc["ResourceRecords"] = json!(records);
    }
    Ok(doc)
}
fn equivalent(a: &Value, b: &Value) -> bool {
    if a["Name"] != b["Name"]
        || a["Type"] != b["Type"]
        || a["TTL"] != b["TTL"]
        || a["AliasTarget"] != b["AliasTarget"]
        || a["SetIdentifier"] != b["SetIdentifier"]
        || a["CidrRoutingConfig"] != b["CidrRoutingConfig"]
        || a["Failover"] != b["Failover"]
        || a["Weight"] != b["Weight"]
        || a["Region"] != b["Region"]
        || a["GeoProximityLocation"] != b["GeoProximityLocation"]
        || a["GeoLocation"] != b["GeoLocation"]
        || (a["MultiValueAnswer"] == true) != (b["MultiValueAnswer"] == true)
        || a["HealthCheckId"] != b["HealthCheckId"]
    {
        return false;
    }
    let kind = text(a, "Type");
    let values = |doc: &Value| {
        list(doc, "ResourceRecords")
            .iter()
            .map(|v| {
                let raw = text(v, "Value");
                let normalized = RecordType::from_str(kind)
                    .ok()
                    .and_then(|t| RData::try_from_str(t, raw).ok())
                    .map(|v| v.to_string())
                    .unwrap_or_else(|| raw.to_owned());
                if ["CNAME", "NS", "PTR", "MX", "SRV", "SOA"].contains(&kind) {
                    normalized.to_ascii_lowercase()
                } else {
                    normalized
                }
            })
            .collect::<std::collections::BTreeSet<_>>()
    };
    values(a) == values(b)
}
pub(crate) fn put_record(db: &Connection, zone: &str, record: &Value) -> Result<(), Error> {
    db.execute("INSERT INTO route53_records(zone,name,kind,identifier,document) VALUES(?1,?2,?3,?4,?5) ON CONFLICT(zone,name,kind,identifier) DO UPDATE SET document=excluded.document",params![id(zone),required(record,"Name")?,required(record,"Type")?,text(record,"SetIdentifier"),record.to_string()])?;
    Ok(())
}
pub(super) fn batch(
    db: &Connection,
    ctx: &Context,
    identifier: &str,
    instance: Option<&str>,
    input: &Value,
) -> Result<Value, Error> {
    let (zone, _) = load(db, ctx, identifier)?;
    let name = required(&zone, "Name")?;
    let batch = &input["ChangeBatch"];
    if text(batch, "Comment").chars().count() > 256 {
        return Err(invalid("Comment exceeds 256 characters"));
    }
    let changes = batch["Changes"]
        .as_array()
        .filter(|v| !v.is_empty() && v.len() <= 1000)
        .ok_or_else(|| {
            Error::new(
                "InvalidChangeBatch",
                "Changes must contain 1 to 1000 entries",
            )
        })?;
    let mut elements = 0;
    let mut characters = 0;
    for change in changes {
        let factor = if change["Action"] == "UPSERT" { 2 } else { 1 };
        let record = &change["ResourceRecordSet"];
        if let Some(values) = record["ResourceRecords"].as_array() {
            if values.len() > 400 && change["Action"] != "DELETE" {
                return Err(Error::new("InvalidChangeBatch", "A record set supports at most 400 values"));
            }
            elements += factor * values.len();
            characters += factor * values.iter().map(|v| text(v, "Value").chars().count()).sum::<usize>();
        } else if record.get("AliasTarget").is_some() {
            elements += factor;
        }
        if elements > 1000 || characters > 32_000 {
            return Err(Error::new("InvalidChangeBatch", "Batch exceeds 1000 records or 32000 value characters"));
        }
    }
    let mut growth = 0;
    let mut crowded = std::collections::BTreeSet::new();
    let advanced = zone["Config"]["HostedZoneTier"] == "ADVANCED";
    let inspect = advanced || guardrails::enabled(&zone, "NS_OCCLUSION_CHECK");
    let mut submitted = Vec::new();
    let discovery = discovery_records(db, identifier)?;
    let mut by_name = db.prepare_cached(
        "SELECT document FROM route53_records WHERE zone=?1 AND name=?2",
    )?;
    let mut protected = db.prepare_cached("SELECT coalesce(comment,'') FROM route53_protections WHERE zone=?1 AND name=?2 AND kind=?3")?;
    for change in changes {
        let mut record = canonical_record(&change["ResourceRecordSet"], name)?;
        // Read only this owner, including writes from earlier changes in this transaction.
        let mut existing = by_name
            .query_map(params![id(identifier), text(&record, "Name")], |row| row.get::<_, String>(0))?
            .map(|row| Ok(serde_json::from_str::<Value>(&row?)?))
            .collect::<Result<Vec<_>, Error>>()?;
        for (_, group) in &discovery {
            for entry in group.as_array().ok_or_else(|| Error::internal("Invalid Cloud Map DNS state"))? {
                let managed = &entry["record"];
                if managed["Name"] == record["Name"] {
                    if managed["Type"] == record["Type"] {
                        return Err(Error::new(
                            "InvalidChangeBatch",
                            "Change Cloud Map registrations through the service discovery API",
                        ));
                    }
                    existing.push(managed.clone());
                }
            }
        }
        if existing.iter().any(|r| {
            r["Name"] == record["Name"]
                && r["Type"] == record["Type"]
                && r["TrafficPolicyInstanceId"].as_str().is_some_and(|owner| Some(owner) != instance)
        }) {
            return Err(Error::new(
                "InvalidChangeBatch",
                "Change traffic-policy records through the traffic-policy instance API",
            ));
        }
        let previous = existing.iter().find(|v| {
            v["Name"] == record["Name"]
                && v["Type"] == record["Type"]
                && v["SetIdentifier"] == record["SetIdentifier"]
        });
        let action = required(change, "Action")?;
        if instance.is_none() && (inspect || record["Type"] == "NS") {
            submitted.push(json!({"Action":action,"ResourceRecordSet":record}));
        }
        let owner = text(&record, "Name");
        let kind = text(&record, "Type");
        if let Some(comment) = protected
            .query_row(params![id(identifier), owner, kind], |r| r.get::<_, String>(0))
            .optional()?
        {
            if action == "UPSERT" && previous.is_some_and(|p| equivalent(p, &record)) {
                continue;
            }
            return Err(Error::new("InvalidChangeBatch", format!("RRSet with DNS name {owner}, type {kind} is protected and cannot be changed. {comment}")));
        }
        match action {
            "CREATE" | "UPSERT" => {
                if let Some(check) = record["HealthCheckId"].as_str() {
                    if !health::exists(db, &ctx.account, check)? {
                        return Err(Error::new(
                            "InvalidChangeBatch",
                            "The health check does not exist in this account",
                        ));
                    }
                }
                if zone["Config"]["PrivateZone"] == true && record["AliasTarget"]["HostedZoneId"] == CLOUDFRONT_ZONE {
                    return Err(Error::new("InvalidChangeBatch", "CloudFront aliases require a public hosted zone"));
                }
                if record["Type"] == "CNAME" && record.get("AliasTarget").is_some()
                    && record["AliasTarget"]["HostedZoneId"] != id(identifier)
                {
                    return Err(Error::unsupported("External CNAME alias targets"));
                }
                if record.get("Failover").is_some() {
                    if let Some(target) = record.get("AliasTarget") {
                        let elb = target["HostedZoneId"] == crate::elbv2_catalog::HOSTED_ZONE;
                        if !elb && text(target, "HostedZoneId") != id(identifier) {
                            return Err(Error::unsupported(
                                "Route 53 external failover alias targets",
                            ));
                        }
                        if instance.is_none() && target["EvaluateTargetHealth"] != true {
                            return Err(Error::new(
                                "InvalidChangeBatch",
                                "Failover aliases require EvaluateTargetHealth=true",
                            ));
                        }
                        let target_name = text(target, "DNSName");
                        if !elb && target_name != name && !target_name.ends_with(&format!(".{name}")) {
                            return Err(Error::new(
                                "InvalidChangeBatch",
                                "Failover alias target must be in the same hosted zone",
                            ));
                        }
                    }
                }
                if change["Action"] == "CREATE" && previous.is_some() {
                    return Err(Error::new(
                        "InvalidChangeBatch",
                        "Record set already exists",
                    ));
                }
                if existing.iter().any(|r| {
                    r["Name"] == record["Name"]
                        && r["Type"] != record["Type"]
                        && (r["Type"] == "CNAME" || record["Type"] == "CNAME")
                }) {
                    return Err(Error::new(
                        "InvalidChangeBatch",
                        "CNAME cannot coexist with another record type",
                    ));
                }
                let siblings = existing
                    .iter()
                    .filter(|r| r["Name"] == record["Name"] && r["Type"] == record["Type"])
                    .collect::<Vec<_>>();
                let routing = &record["CidrRoutingConfig"];
                if siblings.iter().any(|r| {
                    let other = &r["CidrRoutingConfig"];
                    other["CollectionId"] != routing["CollectionId"]
                        || (!routing.is_null() && other["LocationName"] == routing["LocationName"]
                            && r["SetIdentifier"] != record["SetIdentifier"])
                }) {
                    return Err(Error::new("InvalidChangeBatch", "IP-based records require one collection and distinct locations"));
                }
                if !routing.is_null() {
                    let (_, blocks) = cidr::load(db, ctx, text(routing, "CollectionId"))?;
                    let location = text(routing, "LocationName");
                    if zone["Config"]["PrivateZone"] == true || (location != "*" && !blocks.values().any(|v| v == location)) {
                        return Err(Error::new("InvalidChangeBatch", "IP-based routing requires a public zone and valid location"));
                    }
                }
                if siblings.iter().any(|r| {
                    r.get("Weight").is_some() != record.get("Weight").is_some()
                        || r.get("Failover").is_some() != record.get("Failover").is_some()
                        || r.get("Region").is_some() != record.get("Region").is_some()
                        || r.get("GeoProximityLocation").is_some() != record.get("GeoProximityLocation").is_some()
                        || r.get("GeoLocation").is_some() != record.get("GeoLocation").is_some()
                        || (r["MultiValueAnswer"] == true) != (record["MultiValueAnswer"] == true)
                }) {
                    return Err(Error::new(
                        "InvalidChangeBatch",
                        "Different routing policies cannot share a name and type",
                    ));
                }
                if let Some(location) = record.get("GeoLocation") {
                    if siblings.iter().any(|r| {
                        r["SetIdentifier"] != record["SetIdentifier"]
                            && &r["GeoLocation"] == location
                    }) {
                        return Err(Error::new(
                            "InvalidChangeBatch",
                            "Geolocation records require distinct locations",
                        ));
                    }
                }
                if let Some(location) = record.get("GeoProximityLocation") {
                    if siblings.iter().any(|r| {
                        r["SetIdentifier"] != record["SetIdentifier"]
                            && proximity::same_location(&r["GeoProximityLocation"], location)
                    }) {
                        return Err(Error::new(
                            "InvalidChangeBatch",
                            "Geoproximity records require distinct locations",
                        ));
                    }
                }
                if record.get("Region").is_some()
                    && siblings.iter().any(|r| {
                        r["Region"] == record["Region"]
                            && r["SetIdentifier"] != record["SetIdentifier"]
                    })
                {
                    return Err(Error::new(
                        "InvalidChangeBatch",
                        "Latency records require distinct regions",
                    ));
                }
                if record.get("Failover").is_some()
                    && siblings.iter().any(|r| {
                        r["Failover"] == record["Failover"]
                            && r["SetIdentifier"] != record["SetIdentifier"]
                    })
                {
                    return Err(Error::new(
                        "InvalidChangeBatch",
                        "Failover records require distinct PRIMARY and SECONDARY roles",
                    ));
                }
                growth += i32::from(previous.is_none());
                let limit = if record.get("GeoProximityLocation").is_some() { 30 } else { 100 };
                if previous.is_none() && siblings.len() >= limit {
                    crowded.insert((owner.to_owned(), kind.to_owned(), limit));
                }
                if let Some(owner) = instance {
                    record["TrafficPolicyInstanceId"] = json!(owner);
                }
                put_record(db, identifier, &record)?;
            }
            "DELETE" => {
                if record["Name"] == name && (record["Type"] == "NS" || record["Type"] == "SOA") {
                    return Err(Error::new(
                        "InvalidChangeBatch",
                        "Apex NS and SOA records cannot be deleted",
                    ));
                }
                if previous.is_none_or(|p| !equivalent(p, &record)) {
                    return Err(Error::new(
                        "InvalidChangeBatch",
                        "Deletion must match the existing record set",
                    ));
                }
                growth -= 1;
                db.execute(
                    "DELETE FROM route53_records WHERE zone=?1 AND name=?2 AND kind=?3 AND identifier=?4",
                    params![
                        id(identifier),
                        record["Name"].as_str(),
                        record["Type"].as_str(),
                        text(&record,"SetIdentifier")
                    ],
                )?;
            }
            _ => return Err(Error::new("InvalidChangeBatch", "Invalid change action")),
        }
    }
    // A replacement may create its new record before removing the old one.
    for (owner, kind, limit) in crowded {
        let count: i64 = db.query_row(
            "SELECT count(*) FROM route53_records WHERE zone=?1 AND name=?2 AND kind=?3",
            params![id(identifier), owner, kind], |r| r.get(0),
        )?;
        if count > limit as i64 {
            return Err(Error::new("InvalidChangeBatch", format!("At most {limit} records can share a name and type")));
        }
    }
    if growth > 0 && delegation::record_count(db, identifier)? > delegation::RECORD_LIMIT {
        return Err(Error::new("InvalidChangeBatch", "Hosted zone record set limit exceeded"));
    }
    if !submitted.is_empty() {
        guardrails::validate(db, &zone, &submitted)?;
        if advanced {
            activity::validate(db, &zone, &submitted)?;
        }
    }
    let info = change(db,ctx,text(batch,"Comment"))?;
    if advanced && instance.is_none() {
        history::record(db, ctx, &zone, &info, "ChangeResourceRecordSets", submitted)?;
    }
    Ok(json!({"ChangeInfo":info}))
}
fn max_items(query: &Value) -> Result<usize, Error> {
    let n = integer(query, "maxitems", 100, 1000)?;
    if n == 0 {
        return Err(invalid("maxitems must be positive"));
    }
    Ok(n as usize)
}
pub(super) fn path_parts(path: &str) -> Result<Vec<String>, Error> {
    let path = path
        .strip_prefix("/2013-04-01/")
        .ok_or_else(|| invalid("Invalid Route 53 path"))?
        .trim_end_matches('/');
    path.split('/')
        .map(|part| {
            percent_encoding::percent_decode_str(part)
                .decode_utf8()
                .map(|s| s.into_owned())
                .map_err(|_| invalid("Invalid path encoding"))
        })
        .collect::<Result<Vec<_>, _>>()
}
pub(crate) fn dispatch(
    db: &Connection,
    ctx: &Context,
    method: &Method,
    path: &str,
    query: &Value,
    input: &Value,
    validated_vpc: Option<&Value>,
) -> Result<(StatusCode, &'static str, Value), Error> {
    let decoded = path_parts(path)?;
    let parts = decoded.iter().map(|s| id(s)).collect::<Vec<_>>();
    if parts.first().is_some_and(|p| p.starts_with("trafficpolic")) {
        return traffic::dispatch(db, ctx, method, &parts, query, input);
    }
    if parts.first() == Some(&"healthchecksource") {
        return sources::dispatch(db, ctx, method, &parts, query, input, validated_vpc);
    }
    if matches!(parts.first(), Some(&"healthcheck" | &"healthchecks" | &"healthcheckcount" | &"checkeripranges"))
        || parts.first() == Some(&"tags") && matches!(parts.get(1), Some(&"healthcheck" | &"healthchecksource"))
    {
        return health::dispatch(db, ctx, method, &parts, query, input);
    }
    if matches!(parts.first(), Some(&"delegationset" | &"accountlimit" | &"hostedzonelimit" | &"reusabledelegationsetlimit"))
    {
        return delegation::dispatch(db, ctx, method, &parts, query, input);
    }
    if parts.first() == Some(&"queryloggingconfig") {
        return query_logs::dispatch(db, ctx, method, &parts, query, input);
    }
    if method == Method::GET && parts == ["testdnsanswer"] {
        return Ok((StatusCode::OK, "TestDNSAnswer", dns::test_answer(db, ctx, query)?));
    }
    if parts.first() == Some(&"cidrcollection") {
        return cidr::dispatch(db, ctx, method, &parts, query, input);
    }
    if method == Method::GET && parts == ["geolocation"] {
        return Ok((StatusCode::OK, "GetGeoLocation", geo::get(query)?));
    }
    if method == Method::GET && parts == ["geolocations"] {
        return Ok((StatusCode::OK, "ListGeoLocations", geo::list_locations(query)?));
    }
    let mut status = StatusCode::OK;
    let (action, result) = match (method.as_str(), parts.as_slice()) {
        ("POST", ["hostedzone"]) => {
            let name = dns_name(required(input, "Name")?)?;
            if name.starts_with("*.") {
                return Err(invalid("Hosted zone names cannot be wildcards"));
            }
            let reference = required(input, "CallerReference")?;
            if reference.len() > 128 {
                return Err(invalid("CallerReference exceeds 128 bytes"));
            }
            if input.get("DelegationSetId").is_some()
                && (input.get("VPC").is_some()
                    || boolean(&input["HostedZoneConfig"], "PrivateZone", false)?)
            {
                return Err(invalid("Private hosted zones cannot use reusable delegation sets"));
            }
            if text(&input["HostedZoneConfig"], "Comment").len() > 256 {
                return Err(invalid("Comment exceeds 256 bytes"));
            }
            let vpc = input
                .get("VPC")
                .map(|v| self::vpc(db, ctx, v, validated_vpc))
                .transpose()?;
            if input["HostedZoneConfig"].get("PrivateZone").is_some()
                && boolean(&input["HostedZoneConfig"], "PrivateZone", false)? != vpc.is_some()
            {
                return Err(invalid("PrivateZone requires a VPC association"));
            }
            if let Some(vpc) = &vpc {
                associate_conflict(db, ctx, &name, vpc, "")?
            }
            if db.query_row(
                "SELECT EXISTS(SELECT 1 FROM route53_zones WHERE account=?1 AND reference=?2)",
                params![ctx.account, reference],
                |r| r.get::<_, bool>(0),
            )? {
                let mut error = Error::new(
                    "HostedZoneAlreadyExists",
                    "CallerReference has already been used",
                );
                error.status = StatusCode::CONFLICT;
                return Err(error);
            }
            delegation::check_limit(db, ctx, "MAX_HOSTED_ZONES_BY_OWNER")?;
            let identifier = format!(
                "Z{}",
                &uuid::Uuid::new_v4().simple().to_string().to_uppercase()[..20]
            );
            let mut zone = json!({"Id":format!("/hostedzone/{identifier}"),"Name":name,"CallerReference":reference,"Config":{"PrivateZone":vpc.is_some(),"Comment":text(&input["HostedZoneConfig"],"Comment")},"ResourceRecordSetCount":2});
            let tier = input["HostedZoneConfig"]["HostedZoneTier"].as_str().unwrap_or("STANDARD");
            set_tier(&mut zone,tier)?;
            guardrails::configure(&mut zone, input)?;
            let fallback = boolean(input, "EnablePublicDNSFallback", false)?;
            if fallback && (vpc.is_none() || tier != "ADVANCED") {
                return Err(invalid("Public DNS fallback requires an ADVANCED private hosted zone"));
            }
            if vpc.is_some() {
                zone["Features"]["PublicDNSFallbackStatus"] = json!(if fallback { "ENABLED" } else { "DISABLED" });
            }
            let delegation = if input.get("DelegationSetId").is_some() {
                delegation::for_zone(db, ctx, required(input, "DelegationSetId")?, &name)?
            } else {
                json!({"NameServers":(1..=4).map(|i| format!("ns-{i}-{}.aws-emulated.invalid.", identifier.to_lowercase())).collect::<Vec<_>>()})
            };
            let private =
                json!({"VPCs":vpc.iter().collect::<Vec<_>>(),"DelegationSet":delegation,"Tags":[]});
            db.execute("INSERT INTO route53_zones(id,account,name,reference,document,internal) VALUES(?1,?2,?3,?4,?5,?6)",params![identifier,ctx.account,name,reference,zone.to_string(),private.to_string()])?;
            put_record(
                db,
                &identifier,
                &json!({"Name":name,"Type":"NS","TTL":172800,"ResourceRecords":delegation["NameServers"].as_array().expect("nameservers").iter().map(|name|json!({"Value":name})).collect::<Vec<_>>()}),
            )?;
            put_record(
                db,
                &identifier,
                &json!({"Name":name,"Type":"SOA","TTL":900,"ResourceRecords":[{"Value":format!("{} hostmaster.{name} 1 7200 900 1209600 86400", delegation["NameServers"][0].as_str().expect("nameserver"))}]}),
            )?;
            let info = change(db,ctx,"")?;
            if tier == "ADVANCED" {
                history::record(db, ctx, &zone, &info, "CreateHostedZone", Vec::new())?;
            }
            let mut result = json!({"HostedZone":zone,"ChangeInfo":info});
            if let Some(vpc) = vpc {
                result["VPC"] = vpc
            } else {
                result["DelegationSet"] = delegation
            }
            status = StatusCode::CREATED;
            ("CreateHostedZone", result)
        }
        ("GET", ["hostedzone", identifier]) => {
            let (zone, private) = load(db, ctx, identifier)?;
            let mut result = json!({"HostedZone":zone_view(db,&zone)?});
            if zone["Config"]["PrivateZone"] == true {
                result["VPCs"] = Value::Array(list(&private, "VPCs").iter().map(vpc_reference).collect::<Result<_,_>>()?)
            } else {
                result["DelegationSet"] = private["DelegationSet"].clone()
            }
            ("GetHostedZone", result)
        }
        ("POST", ["hostedzone", identifier, "tier"]) => {
            let (mut zone, private) = load(db, ctx, identifier)?;
            let tier = required(input,"HostedZoneTier")?;
            if boolean(input,"DryRun",false)? { return Err(Error::unsupported("UpdateHostedZoneTier DryRun")); }
            if tier == "STANDARD"
                && matches!(text(&zone["Features"], "PublicDNSFallbackStatus"), "ENABLED" | "ENABLING" | "DISABLING")
            {
                return Err(invalid("Disable public DNS fallback before changing to STANDARD"));
            }
            if zone["Config"]["HostedZoneTier"] != tier {
                set_tier(&mut zone,tier)?;
                guardrails::configure(&mut zone, input)?;
                if tier == "STANDARD" {
                    db.execute("DELETE FROM route53_history WHERE zone=?1",[identifier])?;
                }
                save(db,&zone,&private)?;
            }
            ("UpdateHostedZoneTier",json!({}))
        }
        ("GET", ["hostedzone", identifier, "changebatches", change]) => (
            "GetHostedZoneChangeBatch",history::read(db,ctx,identifier,Some(change),false,query)?),
        ("GET", ["hostedzone", identifier, "changebatches"]) => (
            "ListHostedZoneChangeBatches",history::read(db,ctx,identifier,None,false,query)?),
        ("GET", ["hostedzone", identifier, "rrsetchanges"]) => (
            "ListResourceRecordSetChanges",history::read(db,ctx,identifier,None,true,query)?),
        ("POST", ["hostedzone", identifier, "features"]) => {
            let (mut zone, private) = load(db, ctx, identifier)?;
            if input.get("ChangeGuardrails").is_some() {
                guardrails::configure(&mut zone, input)?;
            }
            if boolean(input, "DryRun", false)? {
                return Err(Error::unsupported("UpdateHostedZoneFeatures DryRun"));
            }
            if input.get("EnableAcceleratedRecovery").is_none()
                && input.get("EnablePublicDNSFallback").is_none()
                && input.get("ChangeGuardrails").is_none()
            {
                return Err(invalid("Specify a hosted zone feature to update"));
            }
            if input.get("EnableAcceleratedRecovery").is_some() {
                if zone["Config"]["PrivateZone"] == true {
                    return Err(invalid("Accelerated recovery requires a public hosted zone"));
                }
                let enabled = boolean(input, "EnableAcceleratedRecovery", false)?;
                zone["Features"]["AcceleratedRecoveryStatus"] = json!(if enabled { "ENABLED" } else { "DISABLED" });
            }
            if input.get("EnablePublicDNSFallback").is_some() {
                if zone["Config"]["PrivateZone"] != true || zone["Config"]["HostedZoneTier"] != "ADVANCED" {
                    return Err(invalid("Public DNS fallback requires an ADVANCED private hosted zone"));
                }
                let enabled = boolean(input, "EnablePublicDNSFallback", false)?;
                zone["Features"]["PublicDNSFallbackStatus"] = json!(if enabled { "ENABLED" } else { "DISABLED" });
            }
            // Local changes commit synchronously in the single Route 53 store.
            save(db, &zone, &private)?;
            ("UpdateHostedZoneFeatures", json!({}))
        }
        ("DELETE", ["hostedzone", identifier]) => {
            let (zone, private) = load(db, ctx, identifier)?;
            if zone["Features"]["AcceleratedRecoveryStatus"] == "ENABLED" {
                return Err(invalid("Disable accelerated recovery before deleting the hosted zone"));
            }
            if private.get("CloudMapNamespace").is_some() {
                return Err(invalid(
                    "Delete the owning Cloud Map namespace to remove this hosted zone",
                ));
            }
            if db.query_row("SELECT EXISTS(SELECT 1 FROM route53_protections WHERE zone=?1)", [identifier], |r| r.get::<_, bool>(0))? {
                return Err(Error::new("HostedZoneNotEmpty", "Delete record set protections first"));
            }
            if records(db, identifier)?
                .iter()
                .any(|r| r["Name"] != zone["Name"] || !["NS", "SOA"].contains(&text(r, "Type")))
            {
                return Err(Error::new(
                    "HostedZoneNotEmpty",
                    "Delete resource records before deleting the hosted zone",
                ));
            }
            db.execute("DELETE FROM route53_zones WHERE id=?1", [identifier])?;
            ("DeleteHostedZone", json!({"ChangeInfo":change(db,ctx,"")?}))
        }
        ("POST", ["hostedzone", identifier]) => {
            let (mut zone, private) = load(db, ctx, identifier)?;
            if let Some(comment) = input.get("Comment") {
                if comment.as_str().is_none_or(|s| s.len() > 256) {
                    return Err(invalid("Invalid comment"));
                }
                zone["Config"]["Comment"] = comment.clone();
                save(db, &zone, &private)?;
            }
            (
                "UpdateHostedZoneComment",
                json!({"HostedZone":zone_view(db,&zone)?}),
            )
        }
        ("GET", ["hostedzonecount"]) => (
            "GetHostedZoneCount",
            json!({"HostedZoneCount":zones(db,ctx)?.len()}),
        ),
        ("GET", ["hostedzonesbyvpc"]) => {
            let vpc = required(query, "vpcid")?;
            let region = required(query, "vpcregion")?;
            let max = integer(query, "maxitems", 100, i32::MAX as u64)?;
            if max == 0 {
                return Err(invalid("maxitems must be positive"));
            }
            let invalid_token = || Error::new("InvalidPaginationToken", "Invalid pagination token");
            let after = match query["nexttoken"].as_str().filter(|s| !s.is_empty()) {
                None => String::new(),
                Some(token) => {
                    if token.len() > 1024 {
                        return Err(invalid_token());
                    }
                    let (account, scope_vpc, scope_region, last): (String, String, String, String) =
                        serde_json::from_str(token).map_err(|_| invalid_token())?;
                    if account != ctx.account
                        || scope_vpc != vpc
                        || scope_region != region
                        || !last.starts_with('Z')
                        || last.len() != 21
                        || !last[1..]
                            .bytes()
                            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_lowercase())
                    {
                        return Err(invalid_token());
                    }
                    last
                }
            };
            // Associations belong to Route 53. Reading them remains possible
            // while EC2 is unavailable, just like GetHostedZone.
            let mut stmt = db.prepare("SELECT zone,name,owner FROM route53_vpc_zones
                WHERE account=?1 AND region=?2 AND vpc=?3 AND zone>?4 ORDER BY zone LIMIT ?5")?;
            let rows = stmt.query_map(params![ctx.account,region,vpc,after,max.min(100) as i64+1], |r| {
                Ok(json!({"HostedZoneId":r.get::<_,String>(0)?,"Name":r.get::<_,String>(1)?,
                    "Owner":{"OwningAccount":r.get::<_,String>(2)?}}))
            })?.collect::<Result<Vec<_>,_>>()?;
            let end = rows.len().min(max.min(100) as usize);
            let mut result = json!({"HostedZoneSummaries":rows[..end],"MaxItems":max.to_string()});
            if end < rows.len() {
                result["NextToken"] = json!(serde_json::to_string(&(
                    &ctx.account,
                    vpc,
                    region,
                    text(&rows[end - 1], "HostedZoneId")
                ))?);
            }
            ("ListHostedZonesByVPC", result)
        }
        ("GET", ["hostedzone"]) | ("GET", ["hostedzonesbyname"]) => {
            let byname = parts[0] == "hostedzonesbyname";
            let max = max_items(query)?;
            let filter = query.get("delegationsetid")
                .map(|_| delegation::load(db, ctx, required(query, "delegationsetid")?))
                .transpose()?;
            let mut rows = zones(db, ctx)?
                .into_iter()
                .filter(|(_, internal)| filter.as_ref().is_none_or(|d| internal["DelegationSet"]["Id"] == d["Id"]))
                .map(|(z, _)| zone_view(db, &z))
                .collect::<Result<Vec<_>, _>>()?;
            if let Some(kind) = query["hostedzonetype"].as_str() {
                if kind != "PrivateHostedZone" {
                    return Err(invalid("Invalid hostedzonetype"));
                }
                rows.retain(|z| z["Config"]["PrivateZone"] == true)
            }
            if byname {
                rows.sort_by_key(|z| (sort_name(text(z, "Name")), text(z, "Id").to_owned()));
            }
            let start = if byname {
                if query.get("hostedzoneid").is_some() && query.get("dnsname").is_none() {
                    return Err(invalid("dnsname is required with hostedzoneid"));
                }
                if let Some(name) = query["dnsname"].as_str() {
                    let key = (
                        sort_name(&dns_name(name)?),
                        format!("/hostedzone/{}", id(text(query, "hostedzoneid"))),
                    );
                    rows.iter()
                        .position(|z| (sort_name(text(z, "Name")), text(z, "Id").to_owned()) >= key)
                        .unwrap_or(rows.len())
                } else {
                    0
                }
            } else if let Some(marker) = query["marker"].as_str() {
                rows.iter()
                    .position(|z| id(text(z, "Id")) == id(marker))
                    .ok_or_else(|| invalid("Invalid marker"))?
            } else {
                0
            };
            let end = (start + max).min(rows.len());
            let mut result = json!({"HostedZones":rows[start..end],"IsTruncated":end<rows.len(),"MaxItems":max.to_string()});
            if byname {
                for (q, r) in [("dnsname", "DNSName"), ("hostedzoneid", "HostedZoneId")] {
                    if let Some(v) = query.get(q) {
                        result[r] = v.clone()
                    }
                }
                if end < rows.len() {
                    result["NextDNSName"] = rows[end]["Name"].clone();
                    result["NextHostedZoneId"] = json!(id(text(&rows[end], "Id")))
                }
            } else {
                result["Marker"] = json!(text(query, "marker"));
                if end < rows.len() {
                    result["NextMarker"] = json!(id(text(&rows[end], "Id")))
                }
            }
            (
                if byname {
                    "ListHostedZonesByName"
                } else {
                    "ListHostedZones"
                },
                result,
            )
        }
        ("POST", ["hostedzone", identifier, "rrsetprotection"]) => {
            protections::update(db, ctx, identifier, input, true)?;
            ("CreateResourceRecordSetProtections", json!({}))
        }
        ("POST", ["hostedzone", identifier, "rrsetprotection", "delete"]) => {
            protections::update(db, ctx, identifier, input, false)?;
            ("DeleteResourceRecordSetProtections", json!({}))
        }
        ("GET", ["hostedzone", identifier, "rrsetprotection"]) => (
            "ListResourceRecordSetProtections", protections::page(db, ctx, identifier, query)?
        ),
        ("POST", ["hostedzone", identifier, "rrset"]) => (
            "ChangeResourceRecordSets",
            batch(db, ctx, identifier, None, input)?,
        ),
        ("GET", ["hostedzone", identifier, "rrset"]) => {
            load(db, ctx, identifier)?;
            let mut rows = records(db, identifier)?;
            rows.sort_by_key(|r| {
                (
                    sort_name(text(r, "Name")),
                    text(r, "Type").to_owned(),
                    text(r, "SetIdentifier").to_owned(),
                )
            });
            if query.get("identifier").is_some() && query.get("type").is_none() {
                return Err(invalid("name and type are required with identifier"));
            }
            if query.get("type").is_some() && query.get("name").is_none() {
                return Err(invalid("name is required with type"));
            }
            let start = if let Some(name) = query["name"].as_str() {
                let key = (
                    sort_name(&dns_name(name)?),
                    text(query, "type").to_owned(),
                    text(query, "identifier").to_owned(),
                );
                rows.iter()
                    .position(|r| {
                        (
                            sort_name(text(r, "Name")),
                            text(r, "Type").to_owned(),
                            text(r, "SetIdentifier").to_owned(),
                        ) >= key
                    })
                    .unwrap_or(rows.len())
            } else {
                0
            };
            let max = max_items(query)?;
            let end = (start + max).min(rows.len());
            let mut result = json!({"ResourceRecordSets":rows[start..end],"IsTruncated":end<rows.len(),"MaxItems":max.to_string()});
            if end < rows.len() {
                result["NextRecordName"] = rows[end]["Name"].clone();
                result["NextRecordType"] = rows[end]["Type"].clone();
                if let Some(id) = rows[end].get("SetIdentifier") {
                    result["NextRecordIdentifier"] = id.clone();
                }
            }
            ("ListResourceRecordSets", result)
        }
        ("GET", ["change", identifier]) => {
            let doc: Option<String> = db
                .query_row(
                    "SELECT document FROM route53_changes WHERE account=?1 AND id=?2",
                    params![ctx.account, identifier],
                    |r| r.get(0),
                )
                .optional()?;
            let doc: Value = serde_json::from_str(
                &doc.ok_or_else(|| missing("NoSuchChange", "Change does not exist"))?,
            )?;
            ("GetChange", json!({"ChangeInfo":doc}))
        }
        ("POST", ["tags", "hostedzone"]) => {
            let identifiers = input["ResourceIds"].as_array().filter(|ids| (1..=10).contains(&ids.len()))
                .ok_or_else(|| invalid("ResourceIds requires 1 to 10 hosted zone IDs"))?;
            let mut sets = Vec::with_capacity(identifiers.len());
            for identifier in identifiers {
                let identifier = identifier.as_str().filter(|id| !id.is_empty() && id.len()<=64)
                    .ok_or_else(|| invalid("Invalid hosted zone resource ID"))?;
                let identifier = identifier.strip_prefix("/hostedzone/").unwrap_or(identifier);
                if identifier.is_empty() || identifier.contains('/') { return Err(invalid("Invalid hosted zone resource ID")); }
                let (zone, private) = load(db,ctx,identifier)?;
                sets.push(json!({"ResourceType":"hostedzone","ResourceId":id(required(&zone,"Id")?),"Tags":private["Tags"]}));
            }
            ("ListTagsForResources",json!({"ResourceTagSets":sets}))
        }
        ("POST", ["tags", kind]) => return Err(if *kind == "healthcheck" {
            Error::unsupported("Route 53 health-check tags")
        } else { invalid("ResourceType must be hostedzone or healthcheck") }),
        ("GET" | "POST", ["tags", "hostedzone", identifier]) => {
            let (zone, mut private) = load(db, ctx, identifier)?;
            if method == Method::POST {
                let mut tags = list(&private, "Tags")
                    .iter()
                    .map(|t| (text(t, "Key").to_owned(), text(t, "Value").to_owned()))
                    .collect::<BTreeMap<_, _>>();
                for key in list(input, "RemoveTagKeys") {
                    tags.remove(key.as_str().ok_or_else(|| invalid("Invalid tag key"))?);
                }
                for tag in list(input, "AddTags") {
                    let key = required(&tag, "Key")?;
                    let value = text(&tag, "Value");
                    if key.chars().count() > 128
                        || value.chars().count() > 256
                        || key.to_ascii_lowercase().starts_with("aws:")
                    {
                        return Err(invalid("Invalid tag"));
                    }
                    tags.insert(key.to_owned(), value.to_owned());
                }
                if tags.len() > 50 {
                    return Err(invalid("At most 50 tags are supported"));
                }
                private["Tags"] = json!(
                    tags.into_iter()
                        .map(|(k, v)| json!({"Key":k,"Value":v}))
                        .collect::<Vec<_>>()
                );
                save(db, &zone, &private)?;
                ("ChangeTagsForResource", json!({}))
            } else {
                (
                    "ListTagsForResource",
                    json!({"ResourceTagSet":{"ResourceType":"hostedzone","ResourceId":identifier,"Tags":private["Tags"]}}),
                )
            }
        }
        ("POST" | "GET", ["hostedzone", identifier, "authorizevpcassociation"])
        | ("POST", ["hostedzone", identifier, "deauthorizevpcassociation"]) => {
            let (zone, _) = load(db, ctx, identifier)?;
            if zone["Config"]["PrivateZone"] != true {
                return Err(invalid("VPC association authorizations require a private zone"));
            }
            if method == Method::GET {
                let limit = integer(query, "maxresults", 50, 1000)? as usize;
                if limit == 0 { return Err(invalid("MaxResults must be positive")); }
                let (region, vpc) = if let Some(token) = query["nexttoken"].as_str() {
                    let bad = || Error::new("InvalidPaginationToken", "Invalid VPC authorization token");
                    let (scope, region, vpc): (String, String, String) = serde_json::from_str(token).map_err(|_| bad())?;
                    if scope != *identifier || region.is_empty() || vpc.is_empty() { return Err(bad()); }
                    (region, vpc)
                } else {
                    (String::new(), String::new())
                };
                let mut stmt = db.prepare_cached("SELECT region,vpc FROM route53_vpc_authorizations
                    WHERE zone=?1 AND (region,vpc)>(?2,?3) ORDER BY region,vpc LIMIT ?4")?;
                let mut rows = stmt.query_map(params![identifier, region, vpc, limit as i64 + 1], |r| {
                    Ok(json!({"VPCRegion":r.get::<_,String>(0)?, "VPCId":r.get::<_,String>(1)?}))
                })?.collect::<Result<Vec<_>, _>>()?;
                let mut output = json!({"HostedZoneId":identifier});
                if rows.len() > limit {
                    rows.pop();
                    let last = &rows[limit - 1];
                    output["NextToken"] = json!(serde_json::to_string(&(identifier,&last["VPCRegion"],&last["VPCId"]))?);
                }
                output["VPCs"] = Value::Array(rows);
                ("ListVPCAssociationAuthorizations", output)
            } else {
                let reference = vpc_reference(&input["VPC"])?;
                let vpc = text(&reference, "VPCId");
                if vpc.strip_prefix("vpc-").is_none_or(|s| !matches!(s.len(),8|17) || !s.bytes().all(|c|c.is_ascii_hexdigit())) {
                    return Err(Error::new("InvalidVPCId", "Invalid VPC identifier"));
                }
                let key = [*identifier, text(&reference, "VPCRegion"), vpc];
                if parts[2] == "authorizevpcassociation" {
                    db.execute("INSERT OR IGNORE INTO route53_vpc_authorizations(zone,region,vpc) VALUES(?1,?2,?3)", key)?;
                    let count: i64 = db.query_row("SELECT count(*) FROM route53_vpc_authorizations WHERE zone=?1", [identifier], |r| r.get(0))?;
                    if count > 1000 {
                        return Err(Error::new("TooManyVPCAssociationAuthorizations", "Too many pending VPC authorizations"));
                    }
                    ("CreateVPCAssociationAuthorization", json!({"HostedZoneId":identifier,"VPC":reference}))
                } else {
                    if db.execute("DELETE FROM route53_vpc_authorizations WHERE zone=?1 AND region=?2 AND vpc=?3", key)? == 0 {
                        return Err(missing("VPCAssociationAuthorizationNotFound", "VPC authorization does not exist"));
                    }
                    ("DeleteVPCAssociationAuthorization", json!({}))
                }
            }
        }
        ("POST", ["hostedzone", identifier, "associatevpc"])
        | ("POST", ["hostedzone", identifier, "disassociatevpc"]) => {
            let (zone, mut private, owner) = association_zone(db, identifier)?;
            if zone["Config"]["PrivateZone"] != true {
                return Err(Error::new(
                    "PublicZoneVPCAssociation",
                    "Public zones cannot be associated with VPCs",
                ));
            }
            let adding = parts[2] == "associatevpc";
            let vpc = if adding {
                vpc(db, ctx, &input["VPC"], validated_vpc)?
            } else {
                // Removing a saved association must remain possible during an
                // EC2 outage or after that VPC has been deleted.
                vpc_reference(&input["VPC"])?
            };
            let mut vpcs = list(&private, "VPCs");
            let same = |v: &Value| v["VPCId"] == vpc["VPCId"] && v["VPCRegion"] == vpc["VPCRegion"];
            let position = vpcs.iter().position(|v| same(v) && (owner == ctx.account || v["Owner"] == ctx.account));
            if adding {
                if owner != ctx.account && position.is_none() && !db.query_row(
                    "SELECT EXISTS(SELECT 1 FROM route53_vpc_authorizations WHERE zone=?1 AND region=?2 AND vpc=?3)",
                    [*identifier, text(&vpc, "VPCRegion"), text(&vpc, "VPCId")], |r| r.get::<_,bool>(0))? {
                    let mut e = Error::new("NotAuthorizedException","The zone owner has not authorized this VPC");
                    e.status = StatusCode::UNAUTHORIZED;
                    return Err(e);
                }
                associate_conflict(db, ctx, text(&zone, "Name"), &vpc, text(&zone, "Id"))?;
                if position.is_none() {
                    if vpcs.len() >= 300 {
                        return Err(Error::new("LimitsExceeded","A private hosted zone supports up to 300 VPCs"));
                    }
                    let mut saved = vpc;
                    if owner != ctx.account { saved["Owner"] = json!(ctx.account); }
                    vpcs.push(saved);
                }
            } else {
                let index = position.ok_or_else(|| Error::new("VPCAssociationNotFound","VPC is not associated with this zone"))?;
                if vpcs.len() == 1 {
                    return Err(Error::new(
                        "LastVPCAssociation",
                        "Cannot remove the last VPC association",
                    ));
                }
                vpcs.remove(index);
            }
            private["VPCs"] = json!(vpcs);
            save(db, &zone, &private)?;
            (
                if adding {
                    "AssociateVPCWithHostedZone"
                } else {
                    "DisassociateVPCFromHostedZone"
                },
                json!({"ChangeInfo":change(db,ctx,text(input,"Comment"))?}),
            )
        }
        ("GET", ["hostedzone", identifier, "dnssec"]) => {
            load(db, ctx, identifier)?;
            (
                "GetDNSSEC",
                json!({"Status":{"ServeSignature":"NOT_SIGNING"},"KeySigningKeys":[]}),
            )
        }
        _ => return Err(Error::unsupported("Route 53 operation")),
    };
    Ok((status, action, result))
}
