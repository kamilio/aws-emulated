use super::*;

pub(super) const RECORD_LIMIT: i64 = 10_000;

pub(super) fn record_count(db: &Connection, zone: &str) -> Result<i64, Error> {
    Ok(db.query_row(
        "SELECT (SELECT count(*) FROM route53_records WHERE zone=?1)
              + (SELECT coalesce(sum(json_array_length(document)),0) FROM route53_service_records WHERE zone=?1)",
        [id(zone)], |r| r.get(0),
    )?)
}

fn account_limit(db: &Connection, ctx: &Context, kind: &str) -> Result<(i64, i64, &'static str), Error> {
    let (table, limit, code) = match kind {
        "MAX_HOSTED_ZONES_BY_OWNER" => ("route53_zones", 500, "TooManyHostedZones"),
        "MAX_HEALTH_CHECKS_BY_OWNER" => ("route53_health_checks", 200, "TooManyHealthChecks"),
        "MAX_HEALTH_CHECK_SOURCES_BY_OWNER" => ("route53_health_sources", 5, "TooManyHealthCheckSources"),
        "MAX_REUSABLE_DELEGATION_SETS_BY_OWNER" => ("route53_delegation_sets", 100, "LimitsExceeded"),
        "MAX_TRAFFIC_POLICIES_BY_OWNER" => ("route53_traffic_policies", 50, "TooManyTrafficPolicies"),
        "MAX_TRAFFIC_POLICY_INSTANCES_BY_OWNER" => ("route53_traffic_instances", 5, "TooManyTrafficPolicyInstances"),
        _ => return Err(invalid("Invalid account limit type")),
    };
    if table == "route53_health_sources" {
        sources::reap_deleted(db, ctx)?;
    }
    let count = db.query_row(
        &format!("SELECT count(*) FROM {table} WHERE account=?1"),
        [&ctx.account],
        |r| r.get(0),
    )?;
    Ok((count, limit, code))
}

pub(super) fn check_limit(db: &Connection, ctx: &Context, kind: &str) -> Result<(), Error> {
    let (count, limit, code) = account_limit(db, ctx, kind)?;
    if count >= limit {
        return Err(Error::new(code, format!("Account limit {kind} reached ({limit})")));
    }
    Ok(())
}

pub(super) fn load(db: &Connection, ctx: &Context, identifier: &str) -> Result<Value, Error> {
    let raw: Option<String> = db
        .query_row(
            "SELECT document FROM route53_delegation_sets WHERE account=?1 AND id=?2",
            params![ctx.account, id(identifier)],
            |r| r.get(0),
        )
        .optional()?;
    let raw = raw.ok_or_else(|| {
        let mut error = Error::new(
            "NoSuchDelegationSet",
            "Reusable delegation set does not exist",
        );
        error.status = StatusCode::NOT_FOUND;
        error
    })?;
    Ok(serde_json::from_str(&raw)?)
}

fn count(db: &Connection, ctx: &Context, identifier: &str) -> Result<i64, Error> {
    Ok(db.query_row(
        "SELECT count(*) FROM route53_zones WHERE account=?1 AND json_extract(internal,'$.DelegationSet.Id')=?2",
        params![ctx.account, format!("/delegationset/{}", id(identifier))], |r| r.get(0),
    )?)
}

pub(super) fn for_zone(
    db: &Connection,
    ctx: &Context,
    identifier: &str,
    name: &str,
) -> Result<Value, Error> {
    let delegation = load(db, ctx, identifier)?;
    if count(db, ctx, identifier)? >= 100 {
        return Err(Error::new(
            "TooManyHostedZones",
            "Delegation set has reached its hosted zone limit",
        ));
    }
    let mut stmt = db.prepare("SELECT name,internal FROM route53_zones WHERE account=?1 AND json_extract(document,'$.Config.PrivateZone')=0")?;
    for row in stmt.query_map([&ctx.account], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
    })? {
        let (other, raw) = row?;
        if name == other
            || name.ends_with(&format!(".{other}"))
            || other.ends_with(&format!(".{name}"))
        {
            let internal: Value = serde_json::from_str(&raw)?;
            if list(&internal["DelegationSet"], "NameServers")
                .iter()
                .any(|n| list(&delegation, "NameServers").contains(n))
            {
                return Err(Error::new(
                    "ConflictingDomainExists",
                    "Related hosted zones cannot share name servers",
                ));
            }
        }
    }
    Ok(delegation)
}

pub(super) fn dispatch(
    db: &Connection,
    ctx: &Context,
    method: &Method,
    parts: &[&str],
    query: &Value,
    input: &Value,
) -> Result<(StatusCode, &'static str, Value), Error> {
    let mut status = StatusCode::OK;
    let (action, output) = match (method.as_str(), parts) {
        ("POST", ["delegationset"]) => {
            let reference = required(input, "CallerReference")?;
            if reference.len() > 128 {
                return Err(invalid("CallerReference exceeds 128 bytes"));
            }
            let exists: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM route53_delegation_sets WHERE account=?1 AND reference=?2)", params![ctx.account,reference], |r| r.get(0))?;
            if exists {
                return Err(Error::new(
                    "DelegationSetAlreadyCreated",
                    "CallerReference has already been used",
                ));
            }
            check_limit(db, ctx, "MAX_REUSABLE_DELEGATION_SETS_BY_OWNER")?;
            let identifier = format!(
                "N{}",
                uuid::Uuid::new_v4().simple().to_string().to_uppercase()
            );
            let mut delegation =
                json!({"Id":format!("/delegationset/{identifier}"),"CallerReference":reference});
            if let Some(zone_id) = input.get("HostedZoneId") {
                let zone_id = zone_id
                    .as_str()
                    .filter(|v| !v.is_empty())
                    .ok_or_else(|| invalid("Invalid HostedZoneId"))?;
                let (zone, mut internal) = super::load(db, ctx, zone_id).map_err(|e| {
                    if e.code == "NoSuchHostedZone" {
                        Error::new("HostedZoneNotFound", "Hosted zone does not exist")
                    } else {
                        e
                    }
                })?;
                if zone["Config"]["PrivateZone"] == true {
                    return Err(invalid(
                        "Private hosted zones cannot use reusable delegation sets",
                    ));
                }
                if internal["DelegationSet"].get("Id").is_some() {
                    return Err(Error::new(
                        "DelegationSetAlreadyReusable",
                        "Hosted zone already uses a reusable delegation set",
                    ));
                }
                delegation["NameServers"] = internal["DelegationSet"]["NameServers"].clone();
                internal["DelegationSet"] = delegation.clone();
                save(db, &zone, &internal)?;
            } else {
                delegation["NameServers"] = json!(
                    (1..=4)
                        .map(|i| format!(
                            "ns-{i}-{}.aws-emulated.invalid.",
                            identifier.to_lowercase()
                        ))
                        .collect::<Vec<_>>()
                );
            }
            db.execute("INSERT INTO route53_delegation_sets(account,id,reference,document) VALUES(?1,?2,?3,?4)", params![ctx.account,identifier,reference,delegation.to_string()])?;
            status = StatusCode::CREATED;
            (
                "CreateReusableDelegationSet",
                json!({"DelegationSet":delegation}),
            )
        }
        ("GET", ["delegationset", identifier]) => (
            "GetReusableDelegationSet",
            json!({"DelegationSet":load(db,ctx,identifier)?}),
        ),
        ("DELETE", ["delegationset", identifier]) => {
            load(db, ctx, identifier)?;
            if count(db, ctx, identifier)? > 0 {
                return Err(Error::new(
                    "DelegationSetInUse",
                    "Delegation set is associated with a hosted zone",
                ));
            }
            db.execute(
                "DELETE FROM route53_delegation_sets WHERE account=?1 AND id=?2",
                params![ctx.account, id(identifier)],
            )?;
            ("DeleteReusableDelegationSet", json!({}))
        }
        ("GET", ["delegationset"]) => {
            let max = integer(query, "maxitems", 100, u64::MAX)?.min(100) as usize;
            if max == 0 {
                return Err(invalid("MaxItems must be positive"));
            }
            let marker = id(text(query, "marker"));
            let mut stmt = db.prepare("SELECT document FROM route53_delegation_sets WHERE account=?1 AND id>=?2 ORDER BY id LIMIT ?3")?;
            let mut rows = stmt
                .query_map(params![ctx.account, marker, (max + 1) as i64], |r| {
                    r.get::<_, String>(0)
                })?
                .map(|r| Ok(serde_json::from_str::<Value>(&r?)?))
                .collect::<Result<Vec<_>, Error>>()?;
            let truncated = rows.len() > max;
            let next = if truncated {
                Some(id(text(&rows[max], "Id")).to_owned())
            } else {
                None
            };
            rows.truncate(max);
            let mut out = json!({"DelegationSets":rows,"Marker":marker,"IsTruncated":truncated,"MaxItems":max.to_string()});
            if let Some(next) = next {
                out["NextMarker"] = json!(next);
            }
            ("ListReusableDelegationSets", out)
        }
        ("GET", ["accountlimit", kind]) => {
            let (count, limit, _) = account_limit(db, ctx, kind)?;
            (
                "GetAccountLimit",
                json!({"Limit":{"Type":kind,"Value":limit},"Count":count}),
            )
        }
        ("GET", ["hostedzonelimit", identifier, kind]) => {
            let (zone, internal) = super::load(db, ctx, identifier)?;
            let (count, limit) = match *kind {
                "MAX_RRSETS_BY_ZONE" => {
                    (record_count(db, identifier)?, RECORD_LIMIT)
                }
                "MAX_VPCS_ASSOCIATED_BY_ZONE" => {
                    if zone["Config"]["PrivateZone"] != true {
                        return Err(Error::new(
                            "HostedZoneNotPrivate",
                            "Hosted zone is not private",
                        ));
                    }
                    (list(&internal, "VPCs").len() as i64, 300)
                }
                _ => return Err(invalid("Invalid hosted zone limit type")),
            };
            (
                "GetHostedZoneLimit",
                json!({"Limit":{"Type":kind,"Value":limit},"Count":count}),
            )
        }
        ("GET", ["reusabledelegationsetlimit", identifier, kind]) => {
            if *kind != "MAX_ZONES_BY_REUSABLE_DELEGATION_SET" {
                return Err(invalid("Invalid delegation set limit type"));
            }
            load(db, ctx, identifier)?;
            (
                "GetReusableDelegationSetLimit",
                json!({"Limit":{"Type":kind,"Value":100},"Count":count(db,ctx,identifier)?}),
            )
        }
        _ => return Err(Error::unsupported("Route53 delegation set operation")),
    };
    Ok((status, action, output))
}
