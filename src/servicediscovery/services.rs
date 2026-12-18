use super::*;

fn dns_config(value: &Value, namespace: &Value, previous: Option<&Value>) -> Result<Value, Error> {
    if namespace["Type"] == "HTTP" {
        return Err(invalid("HTTP namespaces cannot contain DNS services"));
    }
    if value
        .get("NamespaceId")
        .is_some_and(|v| v != &namespace["Id"] && v != &namespace["Arn"])
    {
        return Err(invalid("DnsConfig NamespaceId does not match NamespaceId"));
    }
    let records = value["DnsRecords"]
        .as_array()
        .filter(|v| !v.is_empty() && v.len() <= 2)
        .ok_or_else(|| invalid("DNS services require one record type or A and AAAA"))?;
    let mut kinds = std::collections::BTreeSet::new();
    let mut normalized = Vec::new();
    for record in records {
        let kind = required(record, "Type")?;
        if !matches!(kind, "A" | "AAAA" | "CNAME" | "SRV")
            || !kinds.insert(kind)
            || record["TTL"].as_u64().is_none_or(|v| v > 2147483647)
        {
            return Err(invalid("Invalid DNS record type or TTL"));
        }
        normalized.push(json!({"Type":kind,"TTL":record["TTL"]}));
    }
    if kinds.len() == 2 && kinds != std::collections::BTreeSet::from(["A", "AAAA"]) {
        return Err(invalid("Only A and AAAA can be combined"));
    }
    let policy = value
        .get("RoutingPolicy")
        .or_else(|| previous.and_then(|p| p.get("RoutingPolicy")))
        .and_then(Value::as_str)
        .unwrap_or("MULTIVALUE");
    if !matches!(policy, "WEIGHTED" | "MULTIVALUE")
        || (kinds.contains("CNAME") && policy != "WEIGHTED")
    {
        return Err(invalid("Invalid DNS routing policy"));
    }
    if let Some(previous) = previous {
        let previous = previous["DnsRecords"]
            .as_array()
            .expect("records")
            .iter()
            .map(|v| v["Type"].as_str().expect("type"))
            .collect::<std::collections::BTreeSet<_>>();
        if !kinds.is_subset(&previous) {
            return Err(invalid("DNS record types cannot be added or replaced"));
        }
    }
    Ok(json!({"NamespaceId":namespace["Id"],"RoutingPolicy":policy,"DnsRecords":normalized}))
}
fn managed_health(db: &Connection, ns: &Value, doc: &mut Value, config: &Value) -> Result<(), Error> {
    let kind = required(config, "Type")?;
    let threshold = config.get("FailureThreshold").map_or(Some(1), Value::as_u64);
    if !matches!(kind, "HTTP" | "HTTPS" | "TCP")
        || ns["Type"] == "DNS_PRIVATE"
        || doc.get("HealthCheckCustomConfig").is_some()
        || doc["HealthCheckConfig"].get("Type").is_some_and(|old| old != kind)
        || doc["DnsConfig"]["DnsRecords"].as_array().is_some_and(|r| r.iter().any(|v| v["Type"] == "CNAME"))
        || !matches!(threshold, Some(1..=10))
    {
        return Err(invalid("Invalid managed health check configuration"));
    }
    let mut check = json!({"Type":kind, "FailureThreshold":threshold});
    if kind != "TCP" {
        let path = config.get("ResourcePath").map_or(Some("/"), Value::as_str)
            .filter(|v| v.chars().count() <= 255 && !v.chars().any(|c| c.is_whitespace() || c.is_control()))
            .ok_or_else(|| invalid("Invalid health check resource path"))?;
        check["ResourcePath"] = json!(path);
    } else if config.get("ResourcePath").is_some() {
        return Err(invalid("TCP health checks cannot specify ResourcePath"));
    }
    if !cfg!(feature = "route53") {
        if !cfg!(feature = "discovery") {
            return Err(Error::new("ServiceDisabled", "Managed health checks require Route 53"));
        }
        if ns["Type"] == "HTTP" {
            db.execute("INSERT OR IGNORE INTO discovery_remote_namespaces(namespace,revision) VALUES(?1,0)",
                [required(ns, "Id")?])?;
        }
    }
    doc["HealthCheckConfig"] = check;
    Ok(())
}

pub(super) fn validate_name(name: &str) -> Result<(), Error> {
    if name.len() > 127
        || name.split('.').any(|part| {
            part.is_empty()
                || part.len() > 63
                || part.starts_with('-')
                || part.ends_with('-')
                || !part
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b))
        })
    {
        return Err(invalid("Invalid service name"));
    }
    Ok(())
}

pub(super) fn attributes(value: &Value, max: usize) -> Result<Value, Error> {
    let attrs = value
        .as_object()
        .ok_or_else(|| invalid("Attributes must be an object"))?;
    if attrs.len() > max
        || attrs.iter().any(|(k, v)| {
            k.is_empty() || k.chars().count() > 255 || v.as_str().is_none_or(|v| v.chars().count() > 1024)
        })
    {
        return Err(invalid("Invalid attribute key, value or count"));
    }
    Ok(value.clone())
}
pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    match action {
        "CreateService" => {
            let namespace_id = input
                .get("NamespaceId")
                .or_else(|| input["DnsConfig"].get("NamespaceId"))
                .and_then(Value::as_str)
                .ok_or_else(|| invalid("NamespaceId is required"))?;
            let namespace = namespace(db, ctx, namespace_id)?;
            let ns = required(&namespace, "Id")?;
            let name = required(input, "Name")?;
            validate_name(name)?;
            let name = if namespace["Type"] == "HTTP" {
                name.to_owned()
            } else {
                name.to_ascii_lowercase()
            };
            let existing: Option<String> = db
                .query_row(
                    "SELECT id FROM discovery_services WHERE namespace=?1 AND name=?2",
                    params![ns, name],
                    |r| r.get(0),
                )
                .optional()?;
            if let Some(id) = existing {
                let mut error = Error::new(
                    "ServiceAlreadyExists",
                    "A service with this name already exists",
                );
                error.details.insert("ServiceId".into(), json!(id));
                return Err(error);
            }
            if input.get("Type").is_some_and(|v| v != "HTTP") {
                return Err(invalid("Only HTTP is valid as an explicit service Type"));
            }
            let id = identifier("srv");
            let token = input["CreatorRequestId"]
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
            let mut doc = json!({"Id":id,"Arn":arn(ctx,"service",&id),"ResourceOwner":ctx.account,"CreatedByAccount":ctx.account,"Name":name,"NamespaceId":ns,"CreateDate":now(),"CreatorRequestId":token,"Type":"HTTP"});
            description(input, &mut doc)?;
            let tags = tags(&input["Tags"])?;
            if let Some(dns) = input.get("DnsConfig") {
                if input["Type"] == "HTTP" {
                    return Err(invalid("HTTP-only services cannot have DNS records"));
                }
                doc["DnsConfig"] = dns_config(dns, &namespace, None)?;
                doc["Type"] = json!("DNS_HTTP");
                if format!("{name}.{}", required(&namespace, "Name")?).len() > 253 {
                    return Err(invalid("Service DNS name exceeds 253 bytes"));
                }
            }
            if let Some(config) = input.get("HealthCheckCustomConfig") {
                if !config.is_object()
                    || config
                        .get("FailureThreshold")
                        .is_some_and(|v| v.as_u64().is_none_or(|v| !(1..=10).contains(&v)))
                {
                    return Err(invalid("Invalid custom health check"));
                }
                if doc["DnsConfig"]["DnsRecords"]
                    .as_array()
                    .is_some_and(|v| v.iter().any(|v| v["Type"] == "CNAME"))
                {
                    return Err(invalid("CNAME services cannot have health checks"));
                }
                doc["HealthCheckCustomConfig"] = json!({"FailureThreshold":1});
            }
            if let Some(config) = input.get("HealthCheckConfig") {
                managed_health(db, &namespace, &mut doc, config)?;
            }
            db.execute("INSERT INTO discovery_services(id,namespace,name,document,tags) VALUES(?1,?2,?3,?4,?5)",params![id,ns,name,doc.to_string(),tags.to_string()])?;
            Ok(json!({"Service":service(db,ctx,&id)?}))
        }
        "GetService" => Ok(json!({"Service":service(db,ctx,required(input,"Id")?)?})),
        "DeleteService" => {
            let doc = service(db, ctx, required(input, "Id")?)?;
            if doc["InstanceCount"] != 0 {
                return Err(Error::new(
                    "ResourceInUse",
                    "Deregister instances before deleting the service",
                ));
            }
            let id = required(&doc, "Id")?;
            dns::clear(db, id)?;
            db.execute("DELETE FROM discovery_services WHERE id=?1", [id])?;
            Ok(json!({}))
        }
        "UpdateService" => {
            let mut doc = service(db, ctx, required(input, "Id")?)?;
            let ns = namespace(db, ctx, required(&doc, "NamespaceId")?)?;
            if ns["Type"] == "HTTP" {
                return Err(invalid("Services in HTTP namespaces cannot be updated"));
            }
            let update = input
                .get("Service")
                .filter(|v| v.is_object())
                .ok_or_else(|| invalid("Service update is required"))?;
            if update.get("HealthCheckCustomConfig").is_some() {
                return Err(invalid(
                    "Custom health check configuration cannot be updated",
                ));
            }
            description(update, &mut doc)?;
            if let Some(dns) = update.get("DnsConfig") {
                if doc.get("DnsConfig").is_none() {
                    return Err(invalid("DNS cannot be added to an HTTP-only service"));
                }
                doc["DnsConfig"] = dns_config(dns, &ns, doc.get("DnsConfig"))?;
            } else {
                doc.as_object_mut().expect("service").remove("DnsConfig");
                doc["Type"] = json!("HTTP");
            }
            if let Some(config) = update.get("HealthCheckConfig") {
                managed_health(db, &ns, &mut doc, config)?;
            } else if doc.as_object_mut().expect("service").remove("HealthCheckConfig").is_some()
                && !remote::is_remote(db, required(&ns, "Id")?)? {
                #[cfg(feature = "route53")]
                crate::route53::cloudmap::sync_checks(db, ctx, &doc)?;
                #[cfg(not(feature = "route53"))]
                return Err(Error::new("ServiceDisabled", "Restore Route 53 to remove managed health checks"));
            }
            let id = required(&doc, "Id")?;
            db.execute(
                "UPDATE discovery_services SET document=?2 WHERE id=?1",
                params![id, doc.to_string()],
            )?;
            dns::sync(db, ctx, &doc)?;
            operation(
                db,
                ctx,
                "UPDATE_SERVICE",
                json!({"SERVICE":id,"NAMESPACE":doc["NamespaceId"]}),
            )
        }
        "ListServices" => {
            let mut statement=db.prepare("SELECT s.id FROM discovery_services s JOIN discovery_namespaces n ON s.namespace=n.id WHERE n.account=?1 AND n.region=?2 ORDER BY s.id")?;
            let values = statement
                .query_map(params![ctx.account, ctx.region], |r| r.get::<_, String>(0))?
                .map(|id| service(db, ctx, &id?))
                .collect::<Result<Vec<_>, Error>>()?;
            let mut input = input.clone();
            if let Some(filters) = input.get_mut("Filters").and_then(Value::as_array_mut) {
                for f in filters {
                    if f["Name"] == "NAMESPACE_ID"
                        && let Some(values) = f["Values"].as_array_mut()
                    {
                        for v in values {
                            if let Some(id) = v.as_str() {
                                *v = json!(resource_id(ctx, "namespace", id)?);
                            }
                        }
                    }
                }
            }
            page(
                ctx,
                action,
                &input,
                "Services",
                filter(
                    values,
                    &input,
                    &[
                        ("NAMESPACE_ID", "/NamespaceId"),
                        ("RESOURCE_OWNER", "/ResourceOwner"),
                    ],
                )?,
                100,
            )
        }
        "GetServiceAttributes" | "UpdateServiceAttributes" | "DeleteServiceAttributes" => {
            let doc = service(db, ctx, required(input, "ServiceId")?)?;
            let id = required(&doc, "Id")?;
            let saved: String = db.query_row(
                "SELECT attributes FROM discovery_services WHERE id=?1",
                [id],
                |r| r.get(0),
            )?;
            let mut attrs: Value = serde_json::from_str(&saved)?;
            if action == "GetServiceAttributes" {
                return Ok(
                    json!({"ServiceAttributes":{"ServiceArn":doc["Arn"],"ResourceOwner":ctx.account,"Attributes":attrs}}),
                );
            }
            let saved = attrs.as_object_mut().expect("service attributes");
            if action == "UpdateServiceAttributes" {
                let changes = attributes(&input["Attributes"], 30)?;
                let Value::Object(changes) = changes else { unreachable!("validated attributes") };
                if changes.is_empty() {
                    return Err(invalid("At least one service attribute is required"));
                }
                saved.extend(changes);
                if saved.len() > 30 {
                    return Err(Error::new(
                        "ServiceAttributesLimitExceededException",
                        "A service can have at most 30 attributes",
                    ));
                }
            } else {
                let keys = input["Attributes"]
                    .as_array()
                    .filter(|keys| (1..=30).contains(&keys.len()))
                    .ok_or_else(|| invalid("Specify 1 to 30 service attribute keys"))?;
                for key in keys {
                    let key = key.as_str()
                        .filter(|k| (1..=255).contains(&k.chars().count()))
                        .ok_or_else(|| invalid("Invalid service attribute key"))?;
                    saved.remove(key);
                }
            }
            db.execute(
                "UPDATE discovery_services SET attributes=?2 WHERE id=?1",
                params![id, attrs.to_string()],
            )?;
            Ok(json!({}))
        }
        _ => Err(Error::unsupported(action)),
    }
}
