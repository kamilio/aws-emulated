use super::*;
use std::collections::BTreeMap;

pub(super) fn clear(db: &Connection, service: &str) -> Result<(), Error> {
    #[cfg(feature = "route53")]
    {
        crate::route53::cloudmap::clear_records(db, service)
    }
    #[cfg(not(feature = "route53"))]
    {
        let _ = (db, service);
        Ok(())
    }
}

pub(super) fn sync(db: &Connection, ctx: &Context, service: &Value) -> Result<(), Error> {
    let ns = namespace(db, ctx, required(service, "NamespaceId")?)?;
    if remote::is_remote(db, required(&ns, "Id")?)? {
        // Validate before enqueueing. The owner resolves check IDs on delivery.
        groups(db, service, &ns)?;
        return Ok(());
    }
    #[cfg(feature = "route53")]
    let checks = if service.get("HealthCheckConfig").is_some() {
        crate::route53::cloudmap::sync_checks(db, ctx, service)?
    } else {
        BTreeMap::new()
    };
    #[cfg(not(feature = "route53"))]
    if service.get("HealthCheckConfig").is_some() {
        return Err(Error::new("ServiceDisabled", "Restore Route 53 to update managed health checks"));
    }
    let groups = groups(db, service, &ns)?;
    if ns["Type"] == "HTTP" {
        return Ok(());
    }
    #[cfg(feature = "route53")]
    {
        let mut groups = groups;
        let mut previous = None;
        let sid = required(service, "Id")?;
        for (_, records) in groups.values_mut() {
            for entry in records {
                if let Some(check) = checks.get(required(entry, "instance")?) {
                    entry["record"]["HealthCheckId"] = json!(check);
                }
                crate::route53::cloudmap::resolve_alias(db, ctx, sid, &mut previous, entry)?;
            }
        }
        crate::route53::cloudmap::replace_records(
            db,
            ctx,
            required(&ns["Properties"]["DnsProperties"], "HostedZoneId")?,
            required(&ns, "Arn")?,
            sid,
            groups,
        )
    }
    #[cfg(not(feature = "route53"))]
    {
        let _ = groups;
        Err(Error::new(
            "ServiceDisabled",
            "Restore Route 53 to update this locally owned namespace",
        ))
    }
}

pub(super) fn groups(
    db: &Connection,
    service: &Value,
    ns: &Value,
) -> Result<BTreeMap<(String, String), (String, Vec<Value>)>, Error> {
    let sid = required(service, "Id")?;
    let Some(records) = service["DnsConfig"]["DnsRecords"].as_array() else {
        return Ok(BTreeMap::new());
    };
    let zone_name = format!("{}.", required(&ns, "Name")?);
    let name = format!("{}.{}", required(service, "Name")?, zone_name);
    let policy = required(&service["DnsConfig"], "RoutingPolicy")?;
    let mut groups: BTreeMap<(String, String), (String, Vec<Value>)> = BTreeMap::new();
    for (instance, health) in instances::rows(db, sid)? {
        let id = required(&instance, "Id")?;
        let attrs = &instance["Attributes"];
        if let Some(target) = attrs.get("AWS_ALIAS_DNS_NAME") {
            if policy != "WEIGHTED" {
                return Err(invalid("Load balancer aliases require weighted routing"));
            }
            for record in records {
                let kind = required(record, "Type")?;
                let alias = json!({"Name":name,"Type":kind,"SetIdentifier":id,"Weight":1,
                    "AliasTarget":{"DNSName":target,"EvaluateTargetHealth":true}});
                groups
                    .entry((name.clone(), kind.to_owned()))
                    .or_insert_with(|| (policy.to_owned(), vec![]))
                    .1
                    .push(json!({"record":alias,"health":health,"instance":id}));
            }
            continue;
        }
        let mut add = |name: &str,
                       kind: &str,
                       value: String,
                       ttl: &Value,
                       routing: &str|
         -> Result<(), Error> {
            let record =
                json!({"Name":name,"Type":kind,"TTL":ttl,"ResourceRecords":[{"Value":value}]});
            use std::str::FromStr;
            let parsed = hickory_proto::rr::Name::from_ascii(name)
                .map_err(|_| invalid("Invalid service DNS name"))?;
            let record_type = hickory_proto::rr::RecordType::from_str(kind)
                .map_err(|_| invalid("Invalid DNS type"))?;
            hickory_proto::rr::RData::try_from_str(
                record_type,
                required(&record["ResourceRecords"][0], "Value")?,
            )
            .map_err(|_| invalid("Invalid service DNS value"))?;
            let mut record = record;
            record["Name"] = json!(format!(
                "{}.",
                parsed.to_lowercase().to_ascii().trim_end_matches('.')
            ));
            if routing != "SIMPLE" {
                record["SetIdentifier"] = json!(id);
                if routing == "WEIGHTED" {
                    record["Weight"] = json!(1);
                } else {
                    record["MultiValueAnswer"] = json!(true);
                }
            }
            let key = (required(&record, "Name")?.to_owned(), kind.to_owned());
            groups
                .entry(key)
                .or_insert_with(|| (routing.to_owned(), vec![]))
                .1
                .push(json!({"record":record,"health":health,"instance":id}));
            Ok(())
        };
        for record in records {
            let ttl = &record["TTL"];
            match required(record, "Type")? {
                "A" => add(
                    &name,
                    "A",
                    required(attrs, "AWS_INSTANCE_IPV4")?.to_owned(),
                    ttl,
                    policy,
                )?,
                "AAAA" => add(
                    &name,
                    "AAAA",
                    required(attrs, "AWS_INSTANCE_IPV6")?.to_owned(),
                    ttl,
                    policy,
                )?,
                "CNAME" => add(
                    &name,
                    "CNAME",
                    required(attrs, "AWS_INSTANCE_CNAME")?.to_owned(),
                    ttl,
                    policy,
                )?,
                "SRV" => {
                    let target = format!("{id}.{name}");
                    add(
                        &name,
                        "SRV",
                        format!("1 1 {} {target}", required(attrs, "AWS_INSTANCE_PORT")?),
                        ttl,
                        policy,
                    )?;
                    for (attr, kind) in [("AWS_INSTANCE_IPV4", "A"), ("AWS_INSTANCE_IPV6", "AAAA")]
                    {
                        if let Some(value) = attrs[attr].as_str() {
                            add(&target, kind, value.to_owned(), ttl, "SIMPLE")?;
                        }
                    }
                }
                _ => unreachable!("validated DNS type"),
            }
        }
    }
    Ok(groups)
}
