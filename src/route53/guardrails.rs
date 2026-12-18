use super::*;
use std::collections::{HashMap, HashSet};

fn rejection(check: &str, record: &Value, remedy: &str) -> Error {
    Error::new(
        "InvalidChangeBatch",
        format!(
            "{check}: record {} {}: {remedy}",
            text(record, "Name"),
            text(record, "Type")
        ),
    )
}

fn record_key(record: &Value) -> (&str, &str, &str) {
    (
        text(record, "Name"),
        text(record, "Type"),
        text(record, "SetIdentifier"),
    )
}

fn server_name(value: &str) -> String {
    value.trim_end_matches('.').to_ascii_lowercase()
}

pub(super) fn route53_server(value: &str) -> bool {
    if value.ends_with(".aws-emulated.invalid") {
        return true;
    }
    let Some((host, domain)) = value.split_once('.') else {
        return false;
    };
    if domain.starts_with("awsdns-") {
        return true;
    }
    // Recognize a dropped letter in awsdns, without matching other DNS providers.
    host.starts_with("ns-")
        && ["wsdns-", "asdns-", "awdns-", "awsns-", "awsds-", "awsdn-"]
            .iter()
            .any(|prefix| domain.starts_with(prefix))
}

fn valid_server(value: &str) -> bool {
    if let Some(label) = value.strip_suffix(".aws-emulated.invalid") {
        return label
            .strip_prefix("ns-")
            .and_then(|s| s.split_once('-'))
            .is_some_and(|(number, identifier)| {
                matches!(number, "1" | "2" | "3" | "4")
                    && !identifier.is_empty()
                    && identifier.bytes().all(|b| b.is_ascii_alphanumeric())
            });
    }
    let Some((host, domain)) = value.split_once('.') else {
        return false;
    };
    let Some(number) = host.strip_prefix("ns-") else {
        return false;
    };
    if number.is_empty() || number.len() > 4 || !number.bytes().all(|b| b.is_ascii_digit()) {
        return false;
    }
    let Some((network, suffix)) = domain.split_once('.') else {
        return false;
    };
    let Some(network) = network.strip_prefix("awsdns-") else {
        return false;
    };
    let network = network.strip_prefix("cn-").unwrap_or(network);
    network.len() == 2
        && network.bytes().all(|b| b.is_ascii_digit())
        && matches!(suffix, "com" | "net" | "org" | "co.uk" | "cn" | "com.cn")
}

// Called after the entire batch has been applied inside its transaction.
pub(super) fn validate(db: &Connection, zone: &Value, changes: &[Value]) -> Result<(), Error> {
    let occlusion = enabled(zone, "NS_OCCLUSION_CHECK");
    let alias = enabled(zone, "ALIAS_TARGET_CHECK");
    let mut actions = HashMap::new();
    let mut deleted = HashSet::new();
    for change in changes {
        let record = &change["ResourceRecordSet"];
        actions.insert(record_key(record), text(change, "Action"));
        if change["Action"] == "DELETE" {
            deleted.insert((text(record, "Name"), text(record, "Type")));
        }
    }
    let changed = |record: &Value| {
        actions
            .get(&record_key(record))
            .is_some_and(|action| *action != "DELETE")
    };
    if !occlusion
        && !(alias && !deleted.is_empty())
        && !actions
            .iter()
            .any(|((_, kind, _), action)| *kind == "NS" && *action != "DELETE")
    {
        return Ok(());
    }
    let final_records = records(db, text(zone, "Id"))?;
    let apex = text(zone, "Name");
    let ns_changes = final_records
        .iter()
        .filter(|r| r["Type"] == "NS" && changed(r))
        .collect::<Vec<_>>();
    let mut authority_names = HashSet::new();
    for record in &ns_changes {
        for resource in record["ResourceRecords"].as_array().into_iter().flatten() {
            let server = server_name(text(resource, "Value"));
            if route53_server(&server) {
                if !valid_server(&server) {
                    return Err(rejection(
                        "NS_FORMAT_CHECK",
                        record,
                        "Use a correctly formatted Route 53 name server value.",
                    ));
                }
                if zone["Config"]["PrivateZone"] != true && record["Name"] != apex {
                    authority_names.insert(text(record, "Name"));
                }
            }
        }
    }
    if !authority_names.is_empty() {
        let mut authorities: HashMap<String, HashSet<String>> = HashMap::new();
        let mut statement = db.prepare(
            "SELECT json_extract(internal,'$.DelegationSet.NameServers') FROM route53_zones
             WHERE name=?1 AND json_extract(document,'$.Config.PrivateZone')=0",
        )?;
        for name in &authority_names {
            let servers = authorities.entry((*name).to_owned()).or_default();
            for row in statement.query_map([name], |r| r.get::<_, String>(0))? {
                let assigned: Vec<String> = serde_json::from_str(&row?)?;
                servers.extend(assigned.iter().map(|server| server_name(server)));
            }
        }
        for record in &ns_changes {
            if !authority_names.contains(text(record, "Name")) {
                continue;
            }
            for resource in record["ResourceRecords"].as_array().into_iter().flatten() {
                let server = server_name(text(resource, "Value"));
                if route53_server(&server)
                    && !authorities
                        .get(text(record, "Name"))
                        .is_some_and(|servers| servers.contains(&server))
                {
                    return Err(rejection(
                        "NS_DELEGATION_AUTHORITY_CHECK",
                        record,
                        "Create the public hosted zone for this subdomain first and use its assigned name servers.",
                    ));
                }
            }
        }
    }
    if occlusion {
        let delegations = final_records
            .iter()
            .filter(|r| r["Type"] == "NS" && r["Name"] != apex)
            .map(|record| {
                let glue = record["ResourceRecords"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .map(|r| server_name(text(r, "Value")))
                    .collect::<HashSet<_>>();
                (text(record, "Name"), (record, glue))
            })
            .collect::<HashMap<_, _>>();
        for record in &final_records {
            let owner = text(record, "Name");
            let kind = text(record, "Type");
            let mut ancestor = Name::from_ascii(owner).map_err(|_| invalid("Invalid DNS name"))?;
            while !ancestor.is_root() {
                let name = ancestor.to_ascii();
                if let Some((delegation, glue)) = delegations.get(name.as_str()) {
                    let allowed = (owner == name && matches!(kind, "NS" | "DS"))
                        || (matches!(kind, "A" | "AAAA")
                            && glue.contains(owner.trim_end_matches('.')));
                    if !allowed && (changed(record) || changed(delegation)) {
                        return Err(rejection(
                            "NS_OCCLUSION_CHECK",
                            record,
                            "Remove the conflicting delegation or move this record to the delegated hosted zone in the same request.",
                        ));
                    }
                }
                ancestor = ancestor.base_name();
            }
        }
    }
    if alias && !deleted.is_empty() {
        let remaining = final_records
            .iter()
            .map(|r| (text(r, "Name"), text(r, "Type")))
            .collect::<HashSet<_>>();
        for record in &final_records {
            let Some(target) = record.get("AliasTarget") else {
                continue;
            };
            let key = (text(target, "DNSName"), text(record, "Type"));
            if id(text(target, "HostedZoneId")) == id(text(zone, "Id"))
                && deleted.contains(&key)
                && !remaining.contains(&key)
            {
                return Err(rejection(
                    "ALIAS_TARGET_CHECK",
                    record,
                    "Delete or retarget this alias before deleting its last target record of the same name and type.",
                ));
            }
        }
    }
    Ok(())
}

const ADVANCED: [&str; 3] = [
    "ALIAS_TARGET_CHECK",
    "ACTIVE_RECORD_CHECK",
    "ACTIVE_DELEGATION_CHECK",
];

pub(super) fn enabled(zone: &Value, name: &str) -> bool {
    zone["Features"]["ChangeGuardrails"]
        .as_array()
        .is_some_and(|rules| {
            rules
                .iter()
                .any(|rule| rule["Name"] == name && rule["Status"] == "ENABLED")
        })
}

pub(super) fn configure(zone: &mut Value, input: &Value) -> Result<(), Error> {
    let public = zone["Config"]["PrivateZone"] != true;
    let mut rules = vec![json!({"Name":"NS_FORMAT_CHECK","Status":"ENABLED"})];
    if public {
        rules.push(json!({"Name":"NS_DELEGATION_AUTHORITY_CHECK","Status":"ENABLED"}));
    }
    let mandatory = rules.len();
    for name in std::iter::once("NS_OCCLUSION_CHECK").chain(ADVANCED) {
        let on = enabled(zone, name);
        if on && name != "NS_OCCLUSION_CHECK" && zone["Config"]["HostedZoneTier"] != "ADVANCED" {
            return Err(invalid(format!(
                "Disable {name} before changing to STANDARD"
            )));
        }
        rules.push(json!({"Name":name,"Status":if on {"ENABLED"} else {"DISABLED"}}));
    }
    if let Some(changes) = input.get("ChangeGuardrails") {
        let changes = changes
            .as_array()
            .filter(|v| !v.is_empty())
            .ok_or_else(|| invalid("ChangeGuardrails cannot be empty"))?;
        let mut seen = std::collections::BTreeSet::new();
        for rule in changes {
            let name = required(rule, "Name")?;
            let status = required(rule, "Status")?;
            let index = rules
                .iter()
                .position(|r| r["Name"] == name)
                .ok_or_else(|| invalid(format!("Invalid change guardrail {name}")))?;
            if !seen.insert(name) || !matches!(status, "ENABLED" | "DISABLED") {
                return Err(invalid(format!(
                    "Invalid or duplicate guardrail setting for {name}"
                )));
            }
            if index < mandatory && status == "DISABLED" {
                return Err(invalid(format!("{name} cannot be disabled")));
            }
            if status == "ENABLED"
                && ADVANCED.contains(&name)
                && zone["Config"]["HostedZoneTier"] != "ADVANCED"
            {
                return Err(invalid(format!("{name} requires the ADVANCED tier")));
            }
            rules[index]["Status"] = json!(status);
        }
    }
    zone["Features"]["ChangeGuardrails"] = Value::Array(rules);
    Ok(())
}
