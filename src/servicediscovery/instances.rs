use super::*;

fn instance(db: &Connection, service: &str, id: &str) -> Result<Value, Error> {
    let saved: Option<String> = db
        .query_row(
            "SELECT document FROM discovery_instances WHERE service=?1 AND id=?2",
            params![service, id],
            |r| r.get(0),
        )
        .optional()?;
    Ok(serde_json::from_str(
        &saved.ok_or_else(|| missing("Instance"))?,
    )?)
}
pub(crate) fn rows(db: &Connection, service: &str) -> Result<Vec<(Value, String)>, Error> {
    let mut statement =
        db.prepare("SELECT document,health FROM discovery_instances WHERE service=?1 ORDER BY id")?;
    statement
        .query_map([service], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })?
        .map(|r| {
            let (doc, health) = r?;
            Ok((serde_json::from_str(&doc)?, health))
        })
        .collect()
}
fn validate(ctx: &Context, service: &Value, id: &str, attributes: &Value) -> Result<(), Error> {
    if id.len() > 64
        || id.is_empty()
        || !id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_/:.@-".contains(&b))
    {
        return Err(invalid("Invalid instance ID"));
    }
    let mut custom = 0;
    let mut size = 0;
    for (name, value) in attributes.as_object().expect("validated attributes") {
        let value = value.as_str().expect("validated attribute value");
        if !name.bytes().all(|b| b.is_ascii_graphic())
            || value.starts_with([' ', '\t'])
            || !value.bytes().all(|b| b.is_ascii_graphic() || matches!(b, b' ' | b'\t'))
        {
            return Err(invalid("Invalid instance attribute characters"));
        }
        size += name.len() + value.len();
        if !matches!(name.as_str(), "AWS_ALIAS_DNS_NAME" | "AWS_EC2_INSTANCE_ID"
            | "AWS_INIT_HEALTH_STATUS" | "AWS_INSTANCE_CNAME" | "AWS_INSTANCE_IPV4"
            | "AWS_INSTANCE_IPV6" | "AWS_INSTANCE_PORT") {
            custom += 1;
        }
    }
    if custom > 30 || size > 5000 {
        return Err(invalid("Instance attributes exceed 30 custom keys or 5000 characters"));
    }
    if let Some(ip) = attributes.get("AWS_INSTANCE_IPV4") {
        ip.as_str()
            .and_then(|v| v.parse::<std::net::Ipv4Addr>().ok())
            .ok_or_else(|| invalid("Invalid AWS_INSTANCE_IPV4"))?;
    }
    if let Some(ip) = attributes.get("AWS_INSTANCE_IPV6") {
        ip.as_str()
            .and_then(|v| v.parse::<std::net::Ipv6Addr>().ok())
            .ok_or_else(|| invalid("Invalid AWS_INSTANCE_IPV6"))?;
    }
    if let Some(port) = attributes.get("AWS_INSTANCE_PORT") {
        port.as_str()
            .and_then(|v| v.parse::<u16>().ok())
            .filter(|v| *v > 0)
            .ok_or_else(|| invalid("Invalid AWS_INSTANCE_PORT"))?;
    }
    if attributes
        .get("AWS_INIT_HEALTH_STATUS")
        .is_some_and(|v| v != "HEALTHY" && v != "UNHEALTHY")
    {
        return Err(invalid("Invalid AWS_INIT_HEALTH_STATUS"));
    }
    if attributes.get("AWS_ALIAS_DNS_NAME").is_some() {
        let target = required(attributes, "AWS_ALIAS_DNS_NAME")?;
        if ctx.partition() == "aws-us-gov"
            || service["DnsConfig"]["RoutingPolicy"] != "WEIGHTED"
            || attributes.as_object().unwrap().keys().any(|k| k.starts_with("AWS_INSTANCE_") || k == "AWS_EC2_INSTANCE_ID")
            || service["DnsConfig"]["DnsRecords"].as_array().is_none_or(|records|
                records.iter().any(|r| !matches!(r["Type"].as_str(), Some("A" | "AAAA"))))
            || hickory_proto::rr::Name::from_ascii(target).is_err()
        {
            return Err(invalid("A load balancer alias requires a weighted A or AAAA service without instance addresses"));
        }
        return Ok(());
    }
    if let Some(records) = service["DnsConfig"]["DnsRecords"].as_array() {
        for record in records {
            match required(record, "Type")? {
                "A" => {
                    required(attributes, "AWS_INSTANCE_IPV4")?;
                }
                "AAAA" => {
                    required(attributes, "AWS_INSTANCE_IPV6")?;
                }
                "CNAME" => {
                    let name = required(attributes, "AWS_INSTANCE_CNAME")?;
                    let parsed = hickory_proto::rr::Name::from_ascii(name)
                        .map_err(|_| invalid("Invalid AWS_INSTANCE_CNAME"))?;
                    if parsed.is_root() || name.contains('*') {
                        return Err(invalid("Invalid AWS_INSTANCE_CNAME"));
                    }
                }
                "SRV" => {
                    required(attributes, "AWS_INSTANCE_PORT")?;
                    if attributes.get("AWS_INSTANCE_IPV4").is_none()
                        && attributes.get("AWS_INSTANCE_IPV6").is_none()
                    {
                        return Err(invalid("SRV instances need an IPv4 or IPv6 address"));
                    }
                    if id.len() > 63
                        || id.starts_with('-')
                        || id.ends_with('-')
                        || !id
                            .bytes()
                            .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b))
                    {
                        return Err(invalid(
                            "SRV instance IDs must be DNS labels of at most 63 bytes",
                        ));
                    }
                }
                _ => unreachable!("validated record"),
            }
        }
    }
    Ok(())
}
fn discover(db: &Connection, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let name = required(input, "NamespaceName")?;
    let service_name = required(input, "ServiceName")?;
    if name.len() > 1024 || !name.bytes().all(|b| b.is_ascii_graphic()) {
        return Err(invalid("Invalid namespace name"));
    }
    services::validate_name(service_name)?;
    let (id, revision, checked): (Option<String>, Option<i64>, bool) = db.query_row(
        "SELECT s.id,s.revision,json_type(s.document,'$.HealthCheckCustomConfig') IS NOT NULL OR json_type(s.document,'$.HealthCheckConfig') IS NOT NULL
         FROM discovery_namespaces n LEFT JOIN discovery_services s ON s.namespace=n.id AND s.name=?4
         WHERE n.account=?1 AND n.region=?2 AND json_extract(n.document,'$.Properties.HttpProperties.HttpName')=?3",
        params![ctx.account,ctx.region,name,service_name],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    ).optional()?.ok_or_else(|| missing("Namespace"))?;
    let id = id.ok_or_else(|| missing("Service"))?;
    if action == "DiscoverInstancesRevision" {
        return Ok(json!({"InstancesRevision":revision}));
    }
    let max = input
        .get("MaxResults")
        .map(|v| {
            v.as_u64()
                .filter(|v| *v > 0 && *v <= 1000)
                .ok_or_else(|| invalid("MaxResults must be between 1 and 1000"))
        })
        .transpose()?
        .unwrap_or(100) as usize;
    let query = services::attributes(input.get("QueryParameters").unwrap_or(&json!({})), 100)?;
    let optional =
        services::attributes(input.get("OptionalParameters").unwrap_or(&json!({})), 100)?;
    let matches = |doc: &Value, query: &Value| {
        query
            .as_object()
            .expect("attributes")
            .iter()
            .all(|(k, v)| doc["Attributes"].get(k) == Some(v))
    };
    let status = input
        .get("HealthStatus")
        .map(|v| v.as_str().ok_or_else(|| invalid("Invalid HealthStatus")))
        .transpose()?
        .unwrap_or("HEALTHY");
    if !matches!(
        status,
        "HEALTHY" | "UNHEALTHY" | "HEALTHY_OR_ELSE_ALL" | "ALL"
    ) {
        return Err(invalid("Invalid HealthStatus"));
    }
    let status = if checked { status } else { "ALL" };
    // Randomize before truncating. Read only as many documents as needed for
    // a full preferred result, retaining one fallback set for opportunistic filters.
    let limit = if input.get("QueryParameters").is_none()
        && input.get("OptionalParameters").is_none()
        && status != "HEALTHY_OR_ELSE_ALL"
    {
        max as i64
    } else {
        -1
    };
    let mut stmt = db.prepare_cached(
        "SELECT document,health FROM discovery_instances WHERE service=?1
         AND (?2 IN ('ALL','HEALTHY_OR_ELSE_ALL') OR health=?2) ORDER BY random() LIMIT ?3",
    )?;
    let mut rows = stmt.query(params![id, status, limit])?;
    let mut instances = Vec::new();
    let mut best = (false, false);
    while let Some(row) = rows.next()? {
        let health: String = row.get(1)?;
        let doc: Value = serde_json::from_str(&row.get::<_, String>(0)?)?;
        if !matches(&doc, &query) {
            continue;
        }
        let preference = (
            status != "HEALTHY_OR_ELSE_ALL" || health == "HEALTHY",
            matches(&doc, &optional),
        );
        if preference > best {
            best = preference;
            instances.clear();
        }
        if preference == best && instances.len() < max {
            instances.push(json!({"InstanceId":doc["Id"],"NamespaceName":name,
                "ServiceName":service_name,"HealthStatus":health,"Attributes":doc["Attributes"]}));
            if instances.len() == max && best == (true, true) {
                break;
            }
        }
    }
    Ok(json!({"InstancesRevision":revision,"Instances":instances}))
}
pub(crate) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if matches!(action, "DiscoverInstances" | "DiscoverInstancesRevision") {
        return discover(db, ctx, action, input);
    }
    let service = service(db, ctx, required(input, "ServiceId")?)?;
    let sid = required(&service, "Id")?;
    match action {
        "RegisterInstance" => {
            let id = required(input, "InstanceId")?;
            let attrs = services::attributes(&input["Attributes"], 100)?;
            validate(ctx, &service, id, &attrs)?;
            let previous: Option<String> = db
                .query_row(
                    "SELECT health FROM discovery_instances WHERE service=?1 AND id=?2",
                    params![sid, id],
                    |r| r.get(0),
                )
                .optional()?;
            if previous.is_none() {
                if service["InstanceCount"].as_u64().unwrap_or(0) >= 1000 {
                    return Err(Error::new("ResourceLimitExceeded", "Service limit of 1000 instances reached"));
                }
                let count: i64 = db.query_row(
                    "SELECT count(*) FROM discovery_services s JOIN discovery_instances i
                     ON i.service=s.id WHERE s.namespace=?1",
                    [required(&service, "NamespaceId")?],
                    |row| row.get(0),
                )?;
                if count >= 2000 {
                    return Err(Error::new("ResourceLimitExceeded", "Namespace limit of 2000 instances reached"));
                }
            }
            let health = if service.get("HealthCheckCustomConfig").is_some() {
                attrs["AWS_INIT_HEALTH_STATUS"]
                    .as_str()
                    .unwrap_or(previous.as_deref().unwrap_or("HEALTHY"))
            } else if service.get("HealthCheckConfig").is_some() {
                previous.as_deref().unwrap_or("UNKNOWN")
            } else {
                "UNKNOWN"
            };
            let token = input["CreatorRequestId"]
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
            let doc = json!({"Id":id,"Attributes":attrs,"CreatorRequestId":token,"CreatedByAccount":ctx.account});
            db.execute("INSERT INTO discovery_instances(service,id,document,health) VALUES(?1,?2,?3,?4) ON CONFLICT(service,id) DO UPDATE SET document=excluded.document,health=excluded.health",params![sid,id,doc.to_string(),health])?;
            dns::sync(db, ctx, &service)?;
            db.execute(
                "UPDATE discovery_services SET revision=revision+1 WHERE id=?1",
                [sid],
            )?;
            operation(
                db,
                ctx,
                "REGISTER_INSTANCE",
                json!({"NAMESPACE":service["NamespaceId"],"SERVICE":sid,"INSTANCE":id}),
            )
        }
        "DeregisterInstance" => {
            let id = required(input, "InstanceId")?;
            instance(db, sid, id)?;
            db.execute(
                "DELETE FROM discovery_instances WHERE service=?1 AND id=?2",
                params![sid, id],
            )?;
            dns::sync(db, ctx, &service)?;
            db.execute(
                "UPDATE discovery_services SET revision=revision+1 WHERE id=?1",
                [sid],
            )?;
            operation(
                db,
                ctx,
                "DEREGISTER_INSTANCE",
                json!({"NAMESPACE":service["NamespaceId"],"SERVICE":sid,"INSTANCE":id}),
            )
        }
        "GetInstance" => Ok(
            json!({"ResourceOwner":ctx.account,"Instance":instance(db,sid,required(input,"InstanceId")?)?}),
        ),
        "ListInstances" => {
            let values = rows(db, sid)?.into_iter().map(|(doc, _)| doc).collect();
            let mut result = page(ctx, action, input, "Instances", values, 100)?;
            result["ResourceOwner"] = json!(ctx.account);
            Ok(result)
        }
        "UpdateInstanceCustomHealthStatus" => {
            let id = required(input, "InstanceId")?;
            instance(db, sid, id)?;
            if service.get("HealthCheckCustomConfig").is_none() {
                return Err(Error::new(
                    "CustomHealthNotFound",
                    "The service has no custom health check",
                ));
            }
            let status = required(input, "Status")?;
            if !matches!(status, "HEALTHY" | "UNHEALTHY") {
                return Err(invalid("Invalid health status"));
            }
            db.execute(
                "UPDATE discovery_instances SET health=?3 WHERE service=?1 AND id=?2",
                params![sid, id, status],
            )?;
            dns::sync(db, ctx, &service)?;
            Ok(json!({}))
        }
        "GetInstancesHealthStatus" => {
            let mut rows = rows(db, sid)?;
            if let Some(ids) = input.get("Instances") {
                let ids = ids
                    .as_array()
                    .filter(|v| !v.is_empty() && v.len() <= 100 && v.iter().all(Value::is_string))
                    .ok_or_else(|| invalid("Invalid Instances"))?;
                rows.retain(|(doc, _)| ids.contains(&doc["Id"]));
            }
            let paged = page(
                ctx,
                action,
                input,
                "Instances",
                rows.into_iter()
                    .map(|(doc, health)| json!({"Id":doc["Id"],"Health":health}))
                    .collect(),
                100,
            )?;
            let mut result = json!({"Status":paged["Instances"].as_array().expect("instances").iter().map(|v|(v["Id"].as_str().expect("id").to_owned(),v["Health"].clone())).collect::<serde_json::Map<_,_>>()});
            if let Some(token) = paged.get("NextToken") {
                result["NextToken"] = token.clone();
            }
            Ok(result)
        }
        _ => Err(Error::unsupported(action)),
    }
}
