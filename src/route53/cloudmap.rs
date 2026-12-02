//! Route 53 owns Cloud Map hosted zones and their managed DNS records.
use super::*;
#[cfg(feature = "servicediscovery")]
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

#[cfg(feature = "servicediscovery")]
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

#[cfg(feature = "servicediscovery")]
pub(crate) fn create_zone(
    db: &Connection,
    ctx: &Context,
    namespace: &str,
    name: &str,
    vpc: Option<&str>,
    ttl: u64,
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
        None,
    )?;
    let zone = id(required(&created["HostedZone"], "Id")?).to_owned();
    let (doc, mut private) = load(db, ctx, &zone)?;
    private["CloudMapNamespace"] = json!(namespace);
    save(db, &doc, &private)?;
    update_soa(db, ctx, &zone, namespace, ttl)?;
    Ok(zone)
}

#[cfg(feature = "servicediscovery")]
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

#[cfg(feature = "servicediscovery")]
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

#[cfg(feature = "servicediscovery")]
pub(crate) fn clear_records(db: &Connection, service: &str) -> Result<(), Error> {
    db.execute(
        "DELETE FROM route53_service_records WHERE service=?1",
        [service],
    )?;
    Ok(())
}

#[cfg(feature = "servicediscovery")]
pub(crate) fn replace_records(
    db: &Connection,
    ctx: &Context,
    zone: &str,
    namespace: &str,
    service: &str,
    groups: BTreeMap<(String, String), (String, Vec<Value>)>,
) -> Result<(), Error> {
    owned(db, ctx, zone, namespace)?;
    clear_records(db, service)?;
    for ((name, kind), (policy, records)) in groups {
        let conflict: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM route53_records WHERE zone=?1 AND name=?2 AND (kind=?3 OR kind='CNAME' OR ?3='CNAME')) OR EXISTS(SELECT 1 FROM route53_service_records WHERE zone=?1 AND name=?2 AND (kind=?3 OR kind='CNAME' OR ?3='CNAME'))", params![id(zone), name, kind], |r| r.get(0))?;
        if conflict {
            return Err(Error::new(
                "ResourceInUse",
                "DNS record name conflicts with another owner",
            ));
        }
        db.execute("INSERT INTO route53_service_records(service,zone,name,kind,policy,document) VALUES(?1,?2,?3,?4,?5,?6)", params![service, id(zone), name, kind, policy, json!(records).to_string()])?;
    }
    Ok(())
}
