use super::*;
fn missing_instance() -> Error {
    let mut e = Error::new(
        "NoSuchTrafficPolicyInstance",
        "Traffic policy instance not found",
    );
    e.status = StatusCode::NOT_FOUND;
    e
}
fn load_instance(db: &Connection, ctx: &Context, id: &str) -> Result<Value, Error> {
    let raw: Option<String> = db
        .query_row(
            "SELECT document FROM route53_traffic_instances WHERE account=?1 AND id=?2",
            params![ctx.account, id],
            |r| r.get(0),
        )
        .optional()?;
    serde_json::from_str(&raw.ok_or_else(missing_instance)?).map_err(Into::into)
}
fn materialize(
    db: &Connection,
    ctx: &Context,
    doc: &mut Value,
    input: &Value,
) -> Result<(), Error> {
    let policy = load_policy(
        db,
        ctx,
        required(input, "TrafficPolicyId")?,
        number(input, "TrafficPolicyVersion")?,
    )?;
    if doc
        .get("TrafficPolicyType")
        .is_some_and(|v| *v != policy["Type"])
    {
        return Err(invalid(
            "Traffic policy instances cannot change record type",
        ));
    }
    let ttl = integer(input, "TTL", u64::MAX, 2147483647)?;
    if ttl == u64::MAX {
        return Err(invalid("TTL is required"));
    }
    let zone = required(doc, "HostedZoneId")?;
    let name = required(doc, "Name")?;
    let instance = required(doc, "Id")?;
    load(db, ctx, zone)?;
    let rows = document::compile(required(&policy, "Document")?, name, ttl)?;
    db.execute("DELETE FROM route53_records WHERE zone=?1 AND json_extract(document,'$.TrafficPolicyInstanceId')=?2",params![zone,instance])?;
    control::batch(
        db,
        ctx,
        zone,
        &json!({"ChangeBatch":{"Changes":rows.iter().map(|record|json!({"Action":"CREATE","ResourceRecordSet":record})).collect::<Vec<_>>()}}),
    )?;
    for row in rows {
        db.execute("UPDATE route53_records SET document=json_set(document,'$.TrafficPolicyInstanceId',?5) WHERE zone=?1 AND name=?2 AND kind=?3 AND identifier=?4", params![zone,text(&row,"Name"),text(&row,"Type"),text(&row,"SetIdentifier"),instance])?;
    }
    doc["TTL"] = json!(ttl);
    doc["TrafficPolicyId"] = policy["Id"].clone();
    doc["TrafficPolicyVersion"] = policy["Version"].clone();
    doc["TrafficPolicyType"] = policy["Type"].clone();
    doc["State"] = json!("Applied");
    doc["Message"] = json!("");
    Ok(())
}
fn save(db: &Connection, ctx: &Context, doc: &Value) -> Result<(), Error> {
    db.execute("INSERT INTO route53_traffic_instances(account,id,zone,policy,version,document) VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(account,id) DO UPDATE SET policy=excluded.policy,version=excluded.version,document=excluded.document",params![ctx.account,text(doc,"Id"),text(doc,"HostedZoneId"),text(doc,"TrafficPolicyId"),doc["TrafficPolicyVersion"].as_i64(),doc.to_string()])?;
    Ok(())
}
pub(super) fn dispatch(
    db: &Connection,
    ctx: &Context,
    method: &Method,
    p: &[&str],
    q: &Value,
    input: &Value,
) -> Result<(StatusCode, &'static str, Value), Error> {
    let mut status = StatusCode::OK;
    let (action, value) = match (method.as_str(), p) {
        ("POST", ["trafficpolicyinstance"]) => {
            let zone = id(required(input, "HostedZoneId")?);
            load(db, ctx, zone)?;
            let name = dns_name(required(input, "Name")?)?;
            let policy = load_policy(
                db,
                ctx,
                required(input, "TrafficPolicyId")?,
                number(input, "TrafficPolicyVersion")?,
            )?;
            let existing:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM route53_traffic_instances WHERE account=?1 AND zone=?2 AND json_extract(document,'$.Name')=?3 AND json_extract(document,'$.TrafficPolicyType')=?4)",params![ctx.account,zone,name,text(&policy,"Type")],|r|r.get(0))?;
            if existing {
                return Err(Error::new(
                    "TrafficPolicyInstanceAlreadyExists",
                    "A traffic policy instance already owns this name and type",
                ));
            }
            let mut doc =
                json!({"Id":uuid::Uuid::new_v4().to_string(),"HostedZoneId":zone,"Name":name});
            materialize(db, ctx, &mut doc, input)?;
            save(db, ctx, &doc)?;
            status = StatusCode::CREATED;
            (
                "CreateTrafficPolicyInstance",
                json!({"TrafficPolicyInstance":doc}),
            )
        }
        ("GET" | "POST" | "DELETE", ["trafficpolicyinstance", id]) => {
            let mut doc = load_instance(db, ctx, id)?;
            if *method == Method::DELETE {
                db.execute("DELETE FROM route53_records WHERE zone=?1 AND json_extract(document,'$.TrafficPolicyInstanceId')=?2",params![text(&doc,"HostedZoneId"),id])?;
                db.execute(
                    "DELETE FROM route53_traffic_instances WHERE account=?1 AND id=?2",
                    params![ctx.account, id],
                )?;
                ("DeleteTrafficPolicyInstance", json!({}))
            } else {
                if *method == Method::POST {
                    materialize(db, ctx, &mut doc, input)?;
                    save(db, ctx, &doc)?;
                }
                (
                    if *method == Method::POST {
                        "UpdateTrafficPolicyInstance"
                    } else {
                        "GetTrafficPolicyInstance"
                    },
                    json!({"TrafficPolicyInstance":doc}),
                )
            }
        }
        ("GET", ["trafficpolicyinstancecount"]) => {
            let count: i64 = db.query_row(
                "SELECT count(*) FROM route53_traffic_instances WHERE account=?1",
                [&ctx.account],
                |r| r.get(0),
            )?;
            (
                "GetTrafficPolicyInstanceCount",
                json!({"TrafficPolicyInstanceCount":count}),
            )
        }
        ("GET", ["trafficpolicyinstances"])
        | ("GET", ["trafficpolicyinstances", "hostedzone"])
        | ("GET", ["trafficpolicyinstances", "trafficpolicy"]) => {
            let by_zone = p.get(1) == Some(&"hostedzone");
            let by_policy = p.get(1) == Some(&"trafficpolicy");
            let zone = if by_zone {
                let zone = id(required(q, "id")?);
                load(db, ctx, zone)?;
                Some(zone)
            } else {
                None
            };
            let policy = if by_policy {
                let policy = required(q, "id")?;
                let ver = number(q, "version")?;
                load_policy(db, ctx, policy, ver)?;
                Some((policy, ver))
            } else {
                None
            };
            let marker_zone = zone.unwrap_or_else(|| id(text(q, "hostedzoneid")));
            let marker_name = q["trafficpolicyinstancename"]
                .as_str()
                .map(dns_name)
                .transpose()?
                .unwrap_or_default();
            let marker_type = text(q, "trafficpolicyinstancetype");
            if !marker_type.is_empty() && marker_name.is_empty()
                || !marker_name.is_empty() && marker_zone.is_empty()
            {
                return Err(invalid(
                    "Instance markers require hosted zone, then name, then type",
                ));
            }
            let max = limit(q)?;
            let mut stmt=db.prepare("SELECT document FROM route53_traffic_instances WHERE account=?1 AND (?2 IS NULL OR zone=?2) AND (?3 IS NULL OR (policy=?3 AND version=?4)) AND (zone,json_extract(document,'$.Name'),json_extract(document,'$.TrafficPolicyType')) >= (?5,?6,?7) ORDER BY zone,json_extract(document,'$.Name'),json_extract(document,'$.TrafficPolicyType') LIMIT ?8")?;
            let mut rows = stmt
                .query_map(
                    params![
                        ctx.account,
                        zone,
                        policy.map(|v| v.0),
                        policy.map(|v| v.1),
                        marker_zone,
                        marker_name,
                        marker_type,
                        (max + 1) as i64
                    ],
                    |r| r.get::<_, String>(0),
                )?
                .map(|row| Ok(serde_json::from_str::<Value>(&row?)?))
                .collect::<Result<Vec<_>, Error>>()?;
            let next = rows.get(max).cloned();
            let more = next.is_some();
            rows.truncate(max);
            let mut value = json!({"TrafficPolicyInstances":rows,"IsTruncated":more,"MaxItems":max.to_string()});
            if let Some(next) = next {
                value["TrafficPolicyInstanceNameMarker"] = next["Name"].clone();
                value["TrafficPolicyInstanceTypeMarker"] = next["TrafficPolicyType"].clone();
                if !by_zone {
                    value["HostedZoneIdMarker"] = next["HostedZoneId"].clone();
                }
            }
            (
                if by_zone {
                    "ListTrafficPolicyInstancesByHostedZone"
                } else if by_policy {
                    "ListTrafficPolicyInstancesByPolicy"
                } else {
                    "ListTrafficPolicyInstances"
                },
                value,
            )
        }
        _ => return Err(Error::unsupported("Route 53 traffic policy operation")),
    };
    Ok((status, action, value))
}
