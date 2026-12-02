use super::*;
use std::collections::BTreeMap;

pub(super) fn clear(db: &Connection, service: &str) -> Result<(), Error> {
    crate::route53::cloudmap::clear_records(db, service)
}

pub(super) fn sync(db: &Connection, ctx: &Context, service: &Value) -> Result<(), Error> {
    let sid = required(service, "Id")?;
    let Some(records) = service["DnsConfig"]["DnsRecords"].as_array() else {
        return clear(db, sid);
    };
    let ns = namespace(db, ctx, required(service, "NamespaceId")?)?;
    let zone = required(&ns["Properties"]["DnsProperties"], "HostedZoneId")?;
    let zone_name = format!("{}.", required(&ns, "Name")?);
    let name = format!("{}.{}", required(service, "Name")?, zone_name);
    let policy = required(&service["DnsConfig"], "RoutingPolicy")?;
    let mut groups: BTreeMap<(String, String), (String, Vec<Value>)> = BTreeMap::new();
    let mut add = |name: &str,
                   kind: &str,
                   value: String,
                   ttl: &Value,
                   id: &str,
                   health: &str,
                   routing: &str|
     -> Result<(), Error> {
        let record = json!({"Name":name,"Type":kind,"TTL":ttl,"ResourceRecords":[{"Value":value}]});
        let mut record = crate::route53::control::canonical_record(&record, &zone_name)?;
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
    for (instance, health) in instances::rows(db, sid)? {
        let id = required(&instance, "Id")?;
        let attrs = &instance["Attributes"];
        for record in records {
            let ttl = &record["TTL"];
            match required(record, "Type")? {
                "A" => add(
                    &name,
                    "A",
                    required(attrs, "AWS_INSTANCE_IPV4")?.to_owned(),
                    ttl,
                    id,
                    &health,
                    policy,
                )?,
                "AAAA" => add(
                    &name,
                    "AAAA",
                    required(attrs, "AWS_INSTANCE_IPV6")?.to_owned(),
                    ttl,
                    id,
                    &health,
                    policy,
                )?,
                "CNAME" => add(
                    &name,
                    "CNAME",
                    required(attrs, "AWS_INSTANCE_CNAME")?.to_owned(),
                    ttl,
                    id,
                    &health,
                    policy,
                )?,
                "SRV" => {
                    let target = format!("{id}.{name}");
                    add(
                        &name,
                        "SRV",
                        format!("1 1 {} {target}", required(attrs, "AWS_INSTANCE_PORT")?),
                        ttl,
                        id,
                        &health,
                        policy,
                    )?;
                    for (attr, kind) in [("AWS_INSTANCE_IPV4", "A"), ("AWS_INSTANCE_IPV6", "AAAA")]
                    {
                        if let Some(value) = attrs[attr].as_str() {
                            add(&target, kind, value.to_owned(), ttl, id, &health, "SIMPLE")?;
                        }
                    }
                }
                _ => unreachable!("validated DNS type"),
            }
        }
    }
    crate::route53::cloudmap::replace_records(db, ctx, zone, required(&ns, "Arn")?, sid, groups)
}
