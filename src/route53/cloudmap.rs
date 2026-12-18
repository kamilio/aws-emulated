//! Route 53 owns Cloud Map hosted zones and their managed DNS records.
use super::*;
#[cfg(any(feature = "servicediscovery", feature = "discovery"))]
use axum::http::Method;

pub(crate) fn migrate(db: &Connection) -> Result<(), Error> {
    let namespaces: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='discovery_namespaces')", [], |r| r.get(0))?;
    let records: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='discovery_dns_records')", [], |r| r.get(0))?;
    db.execute_batch("BEGIN IMMEDIATE")?;
    let result = (|| {
        if namespaces {
            db.execute("UPDATE route53_zones SET internal=json_set(internal,'$.CloudMapNamespace',(SELECT json_extract(n.document,'$.Arn') FROM discovery_namespaces n WHERE n.zone=route53_zones.id)) WHERE json_extract(internal,'$.CloudMapNamespace') IS NULL AND EXISTS(SELECT 1 FROM discovery_namespaces n WHERE n.zone=route53_zones.id)", [])?;
        }
        if records {
            db.execute_batch("INSERT INTO route53_service_records(service,zone,name,kind,policy,document) SELECT service,zone,name,kind,policy,document FROM discovery_dns_records;
                DROP TABLE discovery_dns_records;")?;
        }
        Ok::<_, Error>(())
    })();
    match result {
        Ok(()) => {
            db.execute_batch("COMMIT")?;
            Ok(())
        }
        Err(error) => {
            db.execute_batch("ROLLBACK")?;
            Err(error)
        }
    }
}

#[cfg(any(feature = "servicediscovery", feature = "discovery"))]
fn owned(
    db: &Connection,
    ctx: &Context,
    zone: &str,
    namespace: &str,
) -> Result<(Value, Value), Error> {
    let (doc, private) = load(db, ctx, zone)?;
    if private["CloudMapNamespace"] != namespace {
        return Err(Error::new(
            "ResourceInUse",
            "Hosted zone belongs to another owner",
        ));
    }
    Ok((doc, private))
}

#[cfg(any(feature = "servicediscovery", feature = "discovery"))]
pub(crate) fn create_zone(
    db: &Connection,
    ctx: &Context,
    namespace: &str,
    name: &str,
    vpc: Option<&str>,
    ttl: u64,
    validated_vpc: Option<&Value>,
) -> Result<String, Error> {
    let mut input = json!({"Name":name,"CallerReference":namespace.rsplit('/').next().unwrap_or(namespace),"HostedZoneConfig":{"Comment":"Created by Cloud Map","PrivateZone":vpc.is_some()}});
    if let Some(vpc) = vpc {
        input["VPC"] = json!({"VPCId":vpc,"VPCRegion":ctx.region});
    }
    let (_, _, created) = control::dispatch(
        db,
        ctx,
        &Method::POST,
        "/2013-04-01/hostedzone",
        &json!({}),
        &input,
        validated_vpc,
    )?;
    let zone = id(required(&created["HostedZone"], "Id")?).to_owned();
    let (doc, mut private) = load(db, ctx, &zone)?;
    private["CloudMapNamespace"] = json!(namespace);
    save(db, &doc, &private)?;
    update_soa(db, ctx, &zone, namespace, ttl)?;
    Ok(zone)
}

#[cfg(any(feature = "servicediscovery", feature = "discovery"))]
pub(crate) fn update_soa(
    db: &Connection,
    ctx: &Context,
    zone: &str,
    namespace: &str,
    ttl: u64,
) -> Result<(), Error> {
    owned(db, ctx, zone, namespace)?;
    let saved: String = db.query_row(
        "SELECT document FROM route53_records WHERE zone=?1 AND kind='SOA'",
        [id(zone)],
        |r| r.get(0),
    )?;
    let mut record: Value = serde_json::from_str(&saved)?;
    record["TTL"] = json!(ttl);
    control::put_record(db, zone, &record)
}

#[cfg(any(feature = "servicediscovery", feature = "discovery"))]
pub(crate) fn delete_zone(
    db: &Connection,
    ctx: &Context,
    zone: &str,
    namespace: &str,
) -> Result<(), Error> {
    let (doc, mut private) = owned(db, ctx, zone, namespace)?;
    private
        .as_object_mut()
        .expect("zone metadata")
        .remove("CloudMapNamespace");
    save(db, &doc, &private)?;
    control::dispatch(
        db,
        ctx,
        &Method::DELETE,
        &format!("/2013-04-01/hostedzone/{}", id(zone)),
        &json!({}),
        &json!({}),
        None,
    )?;
    Ok(())
}

/// Reconcile checks in the same transaction as the owning service and its DNS records.
#[cfg(feature = "servicediscovery")]
pub(crate) fn sync_checks(
    db: &Connection,
    ctx: &Context,
    service: &Value,
) -> Result<BTreeMap<String, String>, Error> {
    let sid = required(service, "Id")?;
    let mut previous = BTreeMap::new();
    let mut query = db.prepare_cached(
        "SELECT json_extract(internal,'$.CloudMapInstance'),document,internal
         FROM route53_health_checks WHERE account=?1 AND json_extract(internal,'$.CloudMapService')=?2",
    )?;
    for row in query.query_map(params![ctx.account, sid], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?))
    })? {
        let (instance, raw, state) = row?;
        previous.insert(instance, (serde_json::from_str::<Value>(&raw)?, state));
    }
    let mut checks = BTreeMap::new();
    if let Some(config) = service.get("HealthCheckConfig").filter(|v| !v.is_null()) {
        for (doc, _) in crate::servicediscovery::instances::rows(db, sid)? {
            let instance = required(&doc, "Id")?;
            let attrs = &doc["Attributes"];
            if attrs.get("AWS_ALIAS_DNS_NAME").is_some() {
                continue;
            }
            let address = attrs["AWS_INSTANCE_IPV4"].as_str()
                .or_else(|| attrs["AWS_INSTANCE_IPV6"].as_str())
                .ok_or_else(|| invalid("Managed health checks require AWS_INSTANCE_IPV4 or AWS_INSTANCE_IPV6"))?;
            let mut input = config.clone();
            input["IPAddress"] = json!(address);
            input["Port"] = json!(required(attrs, "AWS_INSTANCE_PORT")?);
            let identifier = if let Some((mut old, state)) = previous.remove(instance) {
                let desired = health::config(db, ctx, &input)?;
                let id = required(&old, "Id")?.to_owned();
                if old["HealthCheckConfig"] == desired {
                    checks.insert(instance.to_owned(), id);
                    continue;
                }
                health::update_config(db, ctx, &mut old, serde_json::from_str(&state)?, desired)?;
                id
            } else {
                let (_, _, created) = health::dispatch(db, ctx, &Method::POST,
                    &["healthcheck"], &json!({}),
                    &json!({"CallerReference":uuid::Uuid::new_v4().to_string(),"HealthCheckConfig":input}))?;
                let id = required(&created["HealthCheck"], "Id")?;
                db.execute("UPDATE route53_health_checks SET document=json_set(document,'$.LinkedService.ServicePrincipal','servicediscovery.amazonaws.com'),
                    internal=json_set(internal,'$.CloudMapService',?3,'$.CloudMapInstance',?4) WHERE account=?1 AND id=?2",
                    params![ctx.account, id, sid, instance])?;
                id.to_owned()
            };
            db.execute("UPDATE discovery_instances SET health='HEALTHY' WHERE service=?1 AND id=?2",
                params![sid, instance])?;
            checks.insert(instance.to_owned(), identifier);
        }
    }
    for (instance, (check, _)) in previous {
        db.execute("DELETE FROM route53_health_checks WHERE account=?1 AND id=?2",
            params![ctx.account, required(&check, "Id")?])?;
        db.execute("UPDATE discovery_instances SET health='UNKNOWN' WHERE service=?1 AND id=?2",
            params![sid, instance])?;
    }
    Ok(checks)
}

#[cfg(feature = "servicediscovery")]
pub(crate) fn clear_records(db: &Connection, service: &str) -> Result<(), Error> {
    db.execute(
        "DELETE FROM route53_service_records WHERE service=?1",
        [service],
    )?;
    Ok(())
}

#[cfg(any(feature = "servicediscovery", feature = "discovery"))]
pub(crate) fn resolve_alias(
    db: &Connection,
    ctx: &Context,
    service: &str,
    previous: &mut Option<BTreeMap<String, Value>>,
    entry: &mut Value,
) -> Result<(), Error> {
    if entry["record"].get("AliasTarget").is_some() {
        // Keep unchanged bindings even after the load balancer has been deleted.
        if previous.is_none() {
            let mut query = db.prepare_cached(
                "SELECT json_extract(e.value,'$.instance'), json_extract(e.value,'$.record.AliasTarget')
                 FROM route53_service_records r, json_each(r.document) e
                 WHERE r.service=?1 AND json_type(e.value,'$.record.AliasTarget')='object'",
            )?;
            let mut saved = BTreeMap::new();
            for row in query.query_map([service], |r| Ok((r.get(0)?, r.get::<_, String>(1)?)))? {
                let (instance, target) = row?;
                saved.insert(instance, serde_json::from_str(&target)?);
            }
            *previous = Some(saved);
        }
        let instance = required(entry, "instance")?;
        let name = dns_name(required(&entry["record"]["AliasTarget"], "DNSName")?)?;
        let target = match previous.as_ref().and_then(|old| old.get(instance)) {
            Some(old) if old["DNSName"] == name => old.clone(),
            _ => {
                let (zone, _) = dns::load_balancer(db, &ctx.account, &name)?
                    .ok_or_else(|| invalid("Cloud Map alias target must be an existing load balancer"))?;
                json!({"DNSName":name,"HostedZoneId":zone,"EvaluateTargetHealth":true})
            }
        };
        entry["record"]["AliasTarget"] = target;
    }
    Ok(())
}

#[cfg(any(feature = "servicediscovery", feature = "discovery"))]
pub(crate) fn replace_records(
    db: &Connection,
    ctx: &Context,
    zone: &str,
    namespace: &str,
    service: &str,
    groups: BTreeMap<(String, String), (String, Vec<Value>)>,
) -> Result<(), Error> {
    owned(db, ctx, zone, namespace)?;
    let previous: i64 = db.query_row(
        "SELECT coalesce(sum(json_array_length(document)),0) FROM route53_service_records WHERE zone=?1 AND service=?2",
        params![id(zone), service], |r| r.get(0),
    )?;
    let mut growth = -previous;
    db.execute(
        "DELETE FROM route53_service_records WHERE zone=?1 AND service=?2",
        params![id(zone), service],
    )?;
    for ((name, kind), (policy, records)) in groups {
        growth += records.len() as i64;
        let conflict: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM route53_records WHERE zone=?1 AND name=?2 AND (kind=?3 OR kind='CNAME' OR ?3='CNAME')) OR EXISTS(SELECT 1 FROM route53_service_records WHERE zone=?1 AND name=?2 AND (kind=?3 OR kind='CNAME' OR ?3='CNAME'))", params![id(zone), name, kind], |r| r.get(0))?;
        if conflict {
            return Err(Error::new(
                "ResourceInUse",
                "DNS record name conflicts with another owner",
            ));
        }
        db.execute("INSERT INTO route53_service_records(service,zone,name,kind,policy,document) VALUES(?1,?2,?3,?4,?5,?6)", params![service, id(zone), name, kind, policy, json!(records).to_string()])?;
    }
    if growth > 0 && delegation::record_count(db, zone)? > delegation::RECORD_LIMIT {
        return Err(Error::new("ResourceLimitExceeded", "Hosted zone record set limit exceeded"));
    }
    Ok(())
}

#[cfg(feature = "discovery")]
fn receipt(
    db: &Connection,
    namespace: &str,
    revision: i64,
    input: &Value,
) -> Result<Option<Value>, Error> {
    let previous: Option<(i64, String, String)> = db
        .query_row(
            "SELECT revision,request,response FROM route53_cloudmap_requests WHERE namespace=?1",
            [namespace],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    if let Some((saved, request, response)) = previous {
        if saved == revision {
            if serde_json::from_str::<Value>(&request)? != *input {
                return Err(invalid(
                    "A namespace revision cannot be reused for a different request",
                ));
            }
            return Ok(Some(serde_json::from_str(&response)?));
        }
        if saved > revision {
            return Ok(Some(
                json!({"Revision":revision,"Error":{"Code":"StaleOperation","Message":"A newer namespace revision is already committed"}}),
            ));
        }
    }
    Ok(None)
}

#[cfg(feature = "discovery")]
fn apply_records(
    db: &Connection,
    ctx: &Context,
    zone: &str,
    namespace: &str,
    input: &Value,
) -> Result<(), Error> {
    let (doc, _) = owned(db, ctx, zone, namespace)?;
    let mut replacements = Vec::new();
    let services = input["Services"]
        .as_array()
        .ok_or_else(|| invalid("Services must be an array"))?;
    let mut seen = std::collections::BTreeSet::new();
    for service in services {
        let sid = required(service, "ServiceId")?;
        if !sid.starts_with("srv-") || !seen.insert(sid) {
            return Err(invalid("Invalid or duplicate service ID"));
        }
        let mut previous = None;
        let mut groups = BTreeMap::new();
        for group in service["Groups"]
            .as_array()
            .ok_or_else(|| invalid("Groups must be an array"))?
        {
            let name = required(group, "Name")?;
            let kind = required(group, "Type")?;
            let policy = required(group, "Policy")?;
            if !matches!(kind, "A" | "AAAA" | "CNAME" | "SRV")
                || !matches!(policy, "SIMPLE" | "WEIGHTED" | "MULTIVALUE")
            {
                return Err(invalid("Invalid managed DNS type or routing policy"));
            }
            let entries = group["Records"]
                .as_array()
                .filter(|r| !r.is_empty())
                .ok_or_else(|| invalid("Records must not be empty"))?;
            if policy == "SIMPLE" && entries.len() != 1 {
                return Err(invalid("Simple DNS groups require one record"));
            }
            let mut records = vec![];
            let mut ids = std::collections::BTreeSet::new();
            for entry in entries {
                let instance = required(entry, "instance")?;
                let health = required(entry, "health")?;
                if !matches!(health, "HEALTHY" | "UNHEALTHY" | "UNKNOWN") || !ids.insert(instance) {
                    return Err(invalid("Invalid instance health or duplicate instance"));
                }
                let mut resolved = entry.clone();
                resolve_alias(db, ctx, sid, &mut previous, &mut resolved)?;
                let mut raw = resolved["record"].take();
                let map = raw
                    .as_object_mut()
                    .ok_or_else(|| invalid("Invalid managed DNS record"))?;
                for key in ["Weight", "SetIdentifier", "MultiValueAnswer"] {
                    map.remove(key);
                }
                let alias = raw.get("AliasTarget").is_some();
                if alias && (policy != "WEIGHTED" || !matches!(kind, "A" | "AAAA")) {
                    return Err(invalid("Invalid load balancer alias routing policy or record type"));
                }
                let mut record = control::canonical_record(&raw, required(&doc, "Name")?)?;
                if record["Name"] != name
                    || record["Type"] != kind
                    || record["Name"] == doc["Name"]
                    || !alias && record["ResourceRecords"]
                        .as_array()
                        .is_none_or(|r| r.len() != 1)
                {
                    return Err(invalid("Invalid managed record name, type or value count"));
                }
                if policy != "SIMPLE" {
                    record["SetIdentifier"] = json!(instance);
                }
                if policy == "WEIGHTED" {
                    record["Weight"] = json!(1);
                }
                if policy == "MULTIVALUE" {
                    record["MultiValueAnswer"] = json!(true);
                }
                records.push(json!({"record":record,"instance":instance,"health":health}));
            }
            if groups
                .insert(
                    (name.to_owned(), kind.to_owned()),
                    (policy.to_owned(), records),
                )
                .is_some()
            {
                return Err(invalid("Duplicate managed record group"));
            }
        }
        replacements.push((sid, groups));
    }
    db.execute("DELETE FROM route53_service_records WHERE zone=?1", [zone])?;
    for (sid, groups) in replacements {
        replace_records(db, ctx, zone, namespace, sid, groups)?;
    }
    Ok(())
}

/// Local inter-service DNS admission. The owning namespace and revision are
/// checked and committed with the response, including permanent rejections.
#[cfg(feature = "discovery")]
pub async fn apply(
    store: &Store,
    ctx: &Context,
    input: &Value,
    services: Option<&crate::discovery::Discovery>,
) -> Result<Value, Error> {
    let namespace = required(input, "NamespaceArn")?;
    validate_namespace(ctx, namespace)?;
    let revision = input["Revision"]
        .as_i64()
        .filter(|v| *v > 0)
        .ok_or_else(|| invalid("Revision must be positive"))?;
    if let Some(response) = receipt(&*store.lock()?, namespace, revision, input)? {
        return Ok(response);
    }
    let action = required(input, "Action")?;
    let checked = if action == "CREATE" && !cfg!(feature = "ec2") {
        if let Some(vpc) = input["Vpc"].as_str() {
            super::discovered::validate_vpc(
                store,
                ctx,
                &json!({"VPCId":vpc,"VPCRegion":ctx.region}),
                services,
            )
            .await
            .map(Some)
        } else {
            Ok(None)
        }
    } else {
        Ok(None)
    };
    if let Err(error) = &checked {
        if error.status.is_server_error() || error.code == "ServiceDisabled" {
            return Err(Error::new(&error.code, error.message.clone()));
        }
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    if let Some(response) = receipt(&tx, namespace, revision, input)? {
        return Ok(response);
    }
    let previous: Option<Option<String>> = tx
        .query_row(
            "SELECT zone FROM route53_cloudmap_requests WHERE namespace=?1",
            [namespace],
            |r| r.get(0),
        )
        .optional()?;
    let old_zone = previous.clone().flatten();
    tx.execute_batch("SAVEPOINT cloudmap_dns")?;
    let applied = (|| {
        let checked = checked?;
        let ttl = input["TTL"]
            .as_u64()
            .filter(|v| *v <= 2147483647)
            .ok_or_else(|| invalid("Invalid namespace TTL"))?;
        if input
            .get("Vpc")
            .is_some_and(|v| !v.is_null() && !v.is_string())
        {
            return Err(invalid("Invalid VPC ID"));
        }
        match action {
            "CREATE" => {
                if previous.is_some() {
                    return Err(invalid("This namespace identity has already been used"));
                }
                let zone = create_zone(
                    &tx,
                    ctx,
                    namespace,
                    required(input, "Name")?,
                    input["Vpc"].as_str(),
                    ttl,
                    checked.as_ref(),
                )?;
                apply_records(&tx, ctx, &zone, namespace, input)?;
                Ok(Some(zone))
            }
            "UPDATE" => {
                let zone = old_zone
                    .as_deref()
                    .ok_or_else(|| invalid("Namespace has no hosted zone"))?;
                update_soa(&tx, ctx, zone, namespace, ttl)?;
                apply_records(&tx, ctx, zone, namespace, input)?;
                Ok(Some(zone.to_owned()))
            }
            "DELETE" => {
                let zone = old_zone
                    .as_deref()
                    .ok_or_else(|| invalid("Namespace has no hosted zone"))?;
                delete_zone(&tx, ctx, zone, namespace)?;
                Ok(None)
            }
            _ => Err(invalid("Invalid namespace operation")),
        }
    })();
    let (zone, response) = match applied {
        Ok(zone) => {
            tx.execute_batch("RELEASE cloudmap_dns")?;
            (
                zone.clone(),
                json!({"Revision":revision,"HostedZoneId":zone}),
            )
        }
        Err(error) => {
            tx.execute_batch("ROLLBACK TO cloudmap_dns; RELEASE cloudmap_dns")?;
            if error.status.is_server_error() || error.code == "ServiceDisabled" {
                return Err(error);
            }
            (
                old_zone,
                json!({"Revision":revision,"Error":{"Code":error.code,"Message":error.message}}),
            )
        }
    };
    tx.execute("INSERT INTO route53_cloudmap_requests(namespace,revision,request,response,zone) VALUES(?1,?2,?3,?4,?5) ON CONFLICT(namespace) DO UPDATE SET revision=excluded.revision,request=excluded.request,response=excluded.response,zone=excluded.zone",params![namespace,revision,input.to_string(),response.to_string(),zone])?;
    tx.commit()?;
    Ok(response)
}

#[cfg(feature = "discovery")]
fn validate_namespace(ctx: &Context, namespace: &str) -> Result<(), Error> {
    let prefix = format!(
        "arn:{}:servicediscovery:{}:{}:namespace/ns-",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    if namespace
        .strip_prefix(&prefix)
        .is_none_or(|v| v.len() != 16 || !v.bytes().all(|b| b.is_ascii_hexdigit()))
    {
        return Err(invalid(
            "Namespace ARN does not belong to this account and region",
        ));
    }
    Ok(())
}

/// Read live associations only after verifying the namespace owns this zone.
#[cfg(feature = "discovery")]
pub fn get_zone(store: &Store, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let namespace = required(input, "NamespaceArn")?;
    validate_namespace(ctx, namespace)?;
    let zone = required(input, "HostedZoneId")?;
    let (_, internal) = owned(&*store.lock()?, ctx, zone, namespace)?;
    Ok(json!({"NamespaceArn":namespace,"HostedZoneId":zone,"VPCs":internal["VPCs"]}))
}
