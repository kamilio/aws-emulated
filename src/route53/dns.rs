//! Authoritative UDP and TCP DNS over the same persisted Route 53 records.
use super::*;
pub use crate::dns::{Server, bind, resolve};
use hickory_proto::{
    op::{Message, ResponseCode},
    rr::{Record, rdata::A},
};
pub(super) fn load_balancer(
    db: &Connection,
    account: &str,
    name: &str,
) -> Result<Option<(String, std::net::Ipv4Addr, String)>, Error> {
    let exists: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='elbv2_resources' AND type='table')",
        [], |r| r.get(0),
    )?;
    let name = name.strip_prefix("dualstack.").unwrap_or(name);
    if !exists {
        #[cfg(all(feature = "discovery", not(feature = "elbv2")))]
        {
            let row: Option<(String, String, String)> = db.query_row(
                "SELECT zone,address,ip_address_type FROM route53_elb_aliases WHERE account=?1 AND name=?2 AND expires>unixepoch()",
                params![account, name], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            ).optional()?;
            return Ok(row.and_then(|(zone, ip, ip_address_type)| ip.parse().ok().map(|ip| (zone, ip, ip_address_type))));
        }
        #[cfg(any(not(feature = "discovery"), feature = "elbv2"))]
        return Ok(None);
    }
    let mut matched = None;
    let mut stmt = db.prepare_cached(
        "SELECT document FROM elbv2_resources WHERE account=?1 AND kind='loadbalancer'",
    )?;
    for row in stmt.query_map([account], |r| r.get::<_, String>(0))? {
        let lb: Value = serde_json::from_str(&row?)?;
        let advertised = crate::elbv2_catalog::load_balancer_name(&lb)
            .map(|name| dns_name(&name)).transpose()?;
        if (dns_name(text(&lb, "DNSName"))? == name || advertised.as_deref() == Some(name))
            && let Ok(ip) = text(&lb, "DNSName").parse()
        {
            if matched.is_some() {
                return Ok(None);
            }
            matched = Some((required(&lb, "CanonicalHostedZoneId")?.to_owned(), ip, text(&lb, "IpAddressType").to_owned()));
        }
    }
    Ok(matched)
}

fn wire_record(owner: &Name, value: &Value) -> Result<Vec<Record>, Error> {
    let kind = RecordType::from_str(required(value, "Type")?)
        .map_err(|_| Error::internal("Invalid stored DNS type"))?;
    let ttl = value["TTL"]
        .as_u64()
        .ok_or_else(|| Error::internal("Invalid stored DNS TTL"))? as u32;
    list(value, "ResourceRecords")
        .iter()
        .map(|v| {
            let data = RData::try_from_str(kind, required(v, "Value")?)
                .map_err(|_| Error::internal("Invalid stored DNS value"))?;
            Ok(Record::from_rdata(owner.clone(), ttl, data))
        })
        .collect()
}

fn add_addresses(target: &Name, records: &[Value], response: &mut Message) -> Result<(), Error> {
    if response.additionals.iter().any(|record| record.name == *target) {
        return Ok(());
    }
    let owner = target.to_lowercase().to_ascii();
    for address in records.iter().filter(|r| {
        r["Name"] == owner
            && matches!(r["Type"].as_str(), Some("A" | "AAAA"))
            && r.get("AliasTarget").is_none()
    }) {
        response.additionals.extend(wire_record(target, address)?);
    }
    Ok(())
}

pub(crate) fn visible_zones(
    db: &Connection,
    account: &str,
    vpc: Option<&(String, String)>,
) -> Result<Vec<(String, String, Value)>, Error> {
    let mut stmt = db.prepare("SELECT id,name,document FROM route53_zones
        WHERE (account=?1 AND (?2 IS NULL OR json_extract(document,'$.Config.PrivateZone')=0))
           OR id IN (SELECT zone FROM route53_vpc_zones WHERE account=?1 AND region=?2 AND vpc=?3)")?;
    stmt.query_map(
        params![
            account,
            vpc.map(|v| v.0.as_str()),
            vpc.map(|v| v.1.as_str())
        ],
        |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
            ))
        },
    )?
    .map(|row| {
        let (id, name, doc) = row?;
        Ok((id, name, serde_json::from_str(&doc)?))
    })
    .collect()
}
#[derive(Clone, Copy)]
enum Scope<'a> {
    Normal,
    Public,
    Zone(&'a str),
}

struct Resolver<'a> {
    region: &'a str,
    #[cfg(feature = "logs")]
    first_public_zone: std::cell::OnceCell<(String, Name)>,
    origin: std::cell::OnceCell<&'static geo::Origin>,
    elb_health: std::cell::OnceCell<BTreeMap<String, bool>>,
    db: &'a Connection,
    account: &'a str,
    vpc: Option<&'a (String, String)>,
    private_zones: bool,
    subnet: Option<ipnet::IpNet>,
}
impl Resolver<'_> {
    fn geo_rank(&self, record: &Value) -> u8 {
        self.origin.get_or_init(|| geo::origin(self.region, self.subnet))
            .rank(&record["GeoLocation"])
    }

    fn elb_healthy(&self, name: &str) -> Result<bool, Error> {
        let name = name.strip_prefix("dualstack.").unwrap_or(name);
        if let Some(health) = self.elb_health.get() {
            return Ok(health.get(name).copied().unwrap_or(false));
        }
        let mut health = BTreeMap::new();
        let local: bool = self.db.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='elbv2_resources' AND type='table')",
            [], |r| r.get(0),
        )?;
        if local {
            for target in crate::elbv2_catalog::alias_catalog(self.db, self.account)? {
                for key in ["DNSName", "AdvertisedName"] {
                    let name = dns_name(required(&target, key)?)?;
                    health.entry(name).and_modify(|ok| *ok = false).or_insert(target["Healthy"] == true);
                }
            }
        }
        #[cfg(all(feature = "discovery", not(feature = "elbv2")))]
        if !local {
            return Ok(self.db.query_row(
                "SELECT healthy FROM route53_elb_aliases WHERE account=?1 AND name=?2 AND expires>unixepoch()",
                params![self.account, name], |row| row.get(0),
            ).optional()?.unwrap_or(false));
        }
        Ok(self.elb_health.get_or_init(|| health).get(name).copied().unwrap_or(false))
    }

    fn healthy(
        &self,
        record: &Value,
        zone: &str,
        checks: &mut BTreeMap<String, bool>,
        depth: u8,
    ) -> Result<bool, Error> {
        if let Some(check) = record["HealthCheckId"].as_str() {
            if !checks.contains_key(check) {
                let ctx = Context {
                    account: self.account.into(),
                    region: String::new(),
                    endpoint: String::new(),
                    identity: None,
                    access_key: String::new(),
                };
                let healthy = match health::healthy(self.db, &ctx, check) {
                    Ok(value) => value,
                    // AWS permits deleting a check while records still reference it.
                    Err(error) if error.code == "NoSuchHealthCheck" => true,
                    Err(error) => return Err(error),
                };
                checks.insert(check.to_owned(), healthy);
            }
            if !checks[check] {
                return Ok(false);
            }
        }
        let target = &record["AliasTarget"];
        if target["EvaluateTargetHealth"] == true && target["HostedZoneId"] == crate::elbv2_catalog::HOSTED_ZONE {
            return self.elb_healthy(required(target, "DNSName")?);
        }
        if target["EvaluateTargetHealth"] != true || target["HostedZoneId"] != zone {
            return Ok(true);
        }
        if depth >= 16 {
            return Ok(false);
        }
        // Evaluate the target group before its own fail-open choice can hide an outage.
        let name = required(target, "DNSName")?;
        let kind = required(record, "Type")?;
        let key = format!("alias:{kind}:{name}");
        if let Some(ok) = checks.get(&key) {
            return Ok(*ok);
        }
        checks.insert(key.clone(), false);
        let mut stmt = self.db.prepare_cached(
            "SELECT document FROM route53_records WHERE zone=?1 AND name=?2 AND kind=?3",
        )?;
        let mut rows = stmt.query(params![zone, name, kind])?;
        while let Some(row) = rows.next()? {
            let child: Value = serde_json::from_str(&row.get::<_, String>(0)?)?;
            if child.get("GeoLocation").is_some() && self.geo_rank(&child) == 0 {
                continue;
            }
            if self.healthy(&child, zone, checks, depth + 1)? {
                checks.insert(key, true);
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn zone(
        &self,
        name: &str,
        kind: RecordType,
        scope: Scope<'_>,
    ) -> Result<Option<(String, String, Vec<Value>, bool)>, Error> {
        let Some((id, zone_name, doc)) = selected_zone(
            self.db,
            self.account,
            self.vpc,
            self.private_zones && !matches!(scope, Scope::Public),
            name,
            kind,
            match scope { Scope::Zone(id) => Some(id), _ => None },
        )?
        else {
            return Ok(None);
        };
        let mut records = Vec::new();
        let mut groups = BTreeMap::<(String, String), Vec<Value>>::new();
        let mut locations = BTreeMap::new();
        let mut routed = BTreeMap::new();
        let rows = super::records(self.db, &id)?;
        for record in rows {
            if let Some(config) = record.get("CidrRoutingConfig") {
                let collection = text(config, "CollectionId");
                let location = match locations.entry(collection.to_owned()) {
                    std::collections::btree_map::Entry::Occupied(e) => e.into_mut(),
                    std::collections::btree_map::Entry::Vacant(e) => e.insert(self.subnet
                        .map(|net| cidr::location(self.db, self.account, collection, net)).transpose()?.flatten()),
                };
                let key = (text(&record, "Name").to_owned(), text(&record, "Type").to_owned());
                let target = text(config, "LocationName");
                if location.as_deref() == Some(target) {
                    routed.insert(key, record);
                } else if target == "*" {
                    routed.entry(key).or_insert(record);
                }
            } else if record.get("GeoLocation").is_some()
                || record.get("GeoProximityLocation").is_some()
                || record.get("Region").is_some()
                || record.get("Weight").is_some()
                || record.get("Failover").is_some()
                || record["MultiValueAnswer"] == true
            {
                groups
                    .entry((
                        text(&record, "Name").to_owned(),
                        text(&record, "Type").to_owned(),
                    ))
                    .or_default()
                    .push(record);
            } else {
                records.push(record);
            }
        }
        records.extend(routed.into_values());
        let mut checks = BTreeMap::new();
        for ((owner, kind), mut group) in groups {
            let queried = owner == name || owner.starts_with("*.") && name.ends_with(&owner[1..]);
            if group[0].get("GeoLocation").is_some() {
                // Walk subdivision, country, continent and default in that order.
                // If all matching checks fail, use the most specific match.
                group.retain(|record| self.geo_rank(record) > 0);
                if group.is_empty() {
                    // Preserve the owner for NODATA and wildcard suppression.
                    records.push(json!({"Name":owner,"UnmatchedGeoType":kind}));
                    continue;
                }
                group.sort_by_key(|record| std::cmp::Reverse(self.geo_rank(record)));
                let mut selected = 0;
                if queried {
                    for (index, record) in group.iter().enumerate() {
                        if self.healthy(record, &id, &mut checks, 0)? {
                            selected = index;
                            break;
                        }
                    }
                }
                records.push(group.swap_remove(selected));
                continue;
            }
            if queried {
                // If every check fails, fall back to the original group.
                let mut eligible = 0;
                for index in 0..group.len() {
                    if self.healthy(&group[index], &id, &mut checks, 0)? {
                        group.swap(index, eligible);
                        eligible += 1;
                    }
                }
                if eligible > 0 {
                    group.truncate(eligible);
                }
            }
            if group[0]["MultiValueAnswer"] == true {
                if group.len() <= 8 {
                    records.extend(group);
                } else {
                    for _ in 0..8 {
                        let index = uuid::Uuid::new_v4().as_u128() % group.len() as u128;
                        records.push(group.swap_remove(index as usize));
                    }
                }
                continue;
            }
            if group[0].get("Failover").is_some() {
                let primary = group.iter().position(|r| r["Failover"] == "PRIMARY");
                records.push(group.swap_remove(primary.unwrap_or(0)));
                continue;
            }
            if group[0].get("Region").is_some() || group[0].get("GeoProximityLocation").is_some() {
                let (lat, lon) = region_center(self.region).unwrap_or((39.0, -77.0));
                let nearest = group.into_iter().min_by_key(|record| {
                    let location = &record["GeoProximityLocation"];
                    let region = text(record, "Region");
                    let (a, b) = region_center(region)
                        .or_else(|| proximity::point(location))
                        .unwrap_or((lat, lon));
                    let hav = ((lat - a).to_radians() / 2.0).sin().powi(2)
                        + lat.to_radians().cos() * a.to_radians().cos()
                            * ((lon - b).to_radians() / 2.0).sin().powi(2);
                    // Apply bias to arc length, not to its squared half-chord.
                    let angle = 2.0 * hav.sqrt().min(1.0).asin();
                    let bias = location["Bias"].as_f64().unwrap_or_default();
                    (region != self.region, (angle * (1.0 - bias / 100.0) * 1e12) as u64)
                });
                records.extend(nearest);
                continue;
            }
            let total: u64 = group.iter().filter_map(|r| r["Weight"].as_u64()).sum();
            let mut ticket = (uuid::Uuid::new_v4().as_u128()
                % if total == 0 {
                    group.len() as u128
                } else {
                    total as u128
                }) as u64;
            for record in group {
                let weight = if total == 0 {
                    1
                } else {
                    record["Weight"].as_u64().unwrap_or(0)
                };
                if ticket < weight {
                    records.push(record);
                    break;
                }
                ticket -= weight;
            }
        }
        for (policy, group) in discovery_records(self.db, &id)? {
            let group = group
                .as_array()
                .ok_or_else(|| Error::internal("Invalid Cloud Map DNS records"))?;
            let Some(first) = group.first() else {
                continue;
            };
            // The ordinary routing pass already evaluated managed Route 53 checks.
            if group.iter().any(|v| v["record"].get("HealthCheckId").is_some()) {
                continue;
            }
            records.retain(|record| {
                record["Name"] != first["record"]["Name"]
                    || record["Type"] != first["record"]["Type"]
            });
            let mut selected = Vec::new();
            for entry in group {
                if entry["health"] != "UNHEALTHY"
                    && (first["record"]["Name"] != name || self.healthy(&entry["record"], &id, &mut checks, 0)?)
                {
                    selected.push(entry);
                }
            }
            if selected.is_empty() {
                selected.extend(group);
            }
            selected.sort_by_cached_key(|_| uuid::Uuid::new_v4());
            selected.truncate(if policy == "MULTIVALUE" { 8 } else { 1 });
            records.extend(selected.into_iter().map(|v| v["record"].clone()));
        }
        #[cfg(feature = "logs")]
        if doc["Config"]["PrivateZone"] != true && self.first_public_zone.get().is_none() {
            let owner = Name::from_ascii(name).map_err(|_| invalid("Invalid DNS name"))?;
            let _ = self.first_public_zone.set((id.clone(), owner));
        }
        let fallback = self.vpc.is_some()
            && matches!(scope, Scope::Normal)
            && doc["Config"]["PrivateZone"] == true
            && doc["Features"]["PublicDNSFallbackStatus"] == "ENABLED";
        Ok(Some((id, zone_name, records, fallback)))
    }
    fn negative(&self, zone: &str, records: &[Value], response: &mut Message) -> Result<(), Error> {
        if let Some(soa) = records
            .iter()
            .find(|r| r["Name"] == zone && r["Type"] == "SOA")
        {
            for mut record in wire_record(
                &Name::from_ascii(zone).map_err(|_| Error::internal("Invalid zone name"))?,
                soa,
            )? {
                if let RData::SOA(soa) = &record.data {
                    record.ttl = record.ttl.min(soa.minimum)
                }
                response.authorities.push(record);
            }
        }
        Ok(())
    }
    fn alias(
        &self,
        owner: &Name,
        kind: RecordType,
        target: &Value,
        response: &mut Message,
        depth: u8,
    ) -> Result<(), Error> {
        let target_name = required(target, "DNSName")?;
        let zone = required(target, "HostedZoneId")?;
        let local: bool = self.db.query_row(
            "SELECT EXISTS(SELECT 1 FROM route53_zones WHERE account=?1 AND id=?2)
                OR EXISTS(SELECT 1 FROM route53_vpc_zones WHERE zone=?2 AND account=?1 AND region=?3 AND vpc=?4)",
            params![self.account, zone, self.vpc.map(|v| &v.0), self.vpc.map(|v| &v.1)],
            |r| r.get(0),
        )?;
        if local {
            let start = response.answers.len();
            self.resolve(
                &Name::from_ascii(target_name)
                    .map_err(|_| Error::internal("Invalid alias target"))?,
                kind,
                Scope::Zone(zone),
                response,
                depth + 1,
            )?;
            for record in &mut response.answers[start..] {
                record.name = owner.clone();
            }
            return Ok(());
        }
        #[cfg(feature = "cloudfront")]
        if zone == CLOUDFRONT_ZONE {
            let domain = target_name.trim_end_matches('.');
            let distribution = domain.trim_end_matches(".cloudfront.net").to_ascii_uppercase();
            let ipv6: Option<bool> = self.db.query_row(
                "SELECT json_extract(document,'$.DistributionConfig.IsIPV6Enabled') IN (1,'true')
                 FROM cloudfront_distributions WHERE partition='aws' AND account=?1 AND id=?2
                 AND json_extract(document,'$.DomainName')=?3
                 AND json_extract(document,'$.DistributionConfig.Enabled') IN (1,'true')",
                params![self.account, distribution, domain],
                |row| row.get(0),
            ).optional()?;
            if let Some(ipv6) = ipv6 {
                let data = match kind {
                    RecordType::A => RData::A(A(std::net::Ipv4Addr::LOCALHOST)),
                    RecordType::AAAA if ipv6 => RData::AAAA(hickory_proto::rr::rdata::AAAA(std::net::Ipv6Addr::LOCALHOST)),
                    _ => return Ok(()),
                };
                response.answers.push(Record::from_rdata(owner.clone(), 60, data));
                return Ok(());
            }
        }
        if let Some((target_zone, ip, ip_address_type)) = load_balancer(self.db, self.account, target_name)?
            && target_zone == zone
        {
            let data = match kind {
                RecordType::A if ip_address_type != "dualstack-without-public-ipv4" => RData::A(A(ip)),
                RecordType::AAAA if matches!(ip_address_type.as_str(), "dualstack" | "dualstack-without-public-ipv4") => {
                    RData::AAAA(hickory_proto::rr::rdata::AAAA(std::net::Ipv6Addr::LOCALHOST))
                }
                _ => return Ok(()),
            };
            response.answers.push(Record::from_rdata(owner.clone(), 60, data));
            return Ok(());
        }
        Err(Error::internal("Unsupported or missing DNS alias target"))
    }
    fn resolve(
        &self,
        name: &Name,
        kind: RecordType,
        scope: Scope<'_>,
        response: &mut Message,
        depth: u8,
    ) -> Result<(), Error> {
        if depth > 16 {
            return Err(Error::internal("DNS alias or CNAME chain exceeds 16 links"));
        }
        let query = format!("{}.", name.to_lowercase().to_ascii().trim_end_matches('.'));
        let Some((zone_id, zone, records, fallback)) = self.zone(&query, kind, scope)? else {
            if matches!(scope, Scope::Zone(_)) {
                return Err(Error::internal("Missing alias target zone"));
            }
            if response.answers.is_empty() {
                response.metadata.response_code = ResponseCode::Refused;
                response.metadata.authoritative = false;
            }
            return Ok(());
        };
        // Count the queried record, not CNAME/alias targets, glue, or TestDNSAnswer.
        let observe = |record: &Value, ttl: u32| {
            if depth == 0 && !matches!(scope, Scope::Zone(_))
                && let Err(error) = activity::observe(self.db, &zone_id, record, ttl)
            {
                tracing::debug!(%error, "Unable to record Route 53 query activity");
            }
        };
        response.metadata.authoritative = true;
        // An NS set below the apex delegates its subtree when no more-specific local zone exists.
        if let Some(delegation) = records
            .iter()
            .filter(|r| r["Type"] == "NS" && r["Name"] != zone)
            .filter(|r| kind != RecordType::DS || r["Name"] != query)
            .filter(|r| {
                query == text(r, "Name") || query.ends_with(&format!(".{}", text(r, "Name")))
            })
            .max_by_key(|r| text(r, "Name").len())
        {
            response.metadata.authoritative = false;
            let nameservers = wire_record(
                &Name::from_ascii(text(delegation, "Name"))
                    .map_err(|_| Error::internal("Invalid delegation"))?,
                delegation,
            )?;
            for server in &nameservers {
                if let RData::NS(target) = &server.data {
                    add_addresses(&target.0, &records, response)?;
                }
            }
            if let Some(ns) = nameservers.first() {
                observe(delegation, ns.ttl);
            }
            response.authorities.extend(nameservers);
            return Ok(());
        }
        let exists = |owner: &str| {
            records.iter().any(|r| {
                text(r, "Name") == owner || text(r, "Name").ends_with(&format!(".{owner}"))
            })
        };
        let owner = if exists(&query) {
            query.clone()
        } else {
            let mut parent = query.as_str();
            loop {
                let Some((_, rest)) = parent.split_once('.') else {
                    break String::new();
                };
                parent = rest;
                if exists(parent) {
                    break format!("*.{parent}");
                }
                if parent.is_empty() {
                    break String::new();
                }
            }
        };
        let owned = records
            .iter()
            .filter(|r| r["Name"] == owner && r.get("Type").is_some())
            .collect::<Vec<_>>();
        let selected = owned
            .iter()
            .filter(|r| kind == RecordType::ANY || text(r, "Type") == kind.to_string())
            .copied()
            .collect::<Vec<_>>();
        if !selected.is_empty() {
            for value in selected {
                let start = response.answers.len();
                if let Some(target) = value.get("AliasTarget") {
                    let kind = RecordType::from_str(required(value, "Type")?)
                        .map_err(|_| Error::internal("Invalid alias type"))?;
                    self.alias(name, kind, target, response, depth)?;
                } else {
                    let answers = wire_record(name, value)?;
                    for answer in &answers {
                        let target_name = match &answer.data {
                            RData::SRV(srv) => &srv.target,
                            RData::MX(mx) => &mx.exchange,
                            _ => continue,
                        };
                        add_addresses(target_name, &records, response)?;
                    }
                    response.answers.extend(answers)
                }
                if let Some(answer) = response.answers.get(start) {
                    observe(value, answer.ttl);
                }
            }
            if response.answers.is_empty() {
                self.negative(&zone, &records, response)?
            }
            return Ok(());
        }
        if records.iter().any(|r| r["Name"] == owner
            && (r["UnmatchedGeoType"] == kind.to_string() || r["UnmatchedGeoType"] == "CNAME"
                || kind == RecordType::ANY && r.get("UnmatchedGeoType").is_some()))
        {
            return self.negative(&zone, &records, response);
        }
        if matches!(scope, Scope::Zone(_)) && depth > 0 {
            return Err(Error::internal("Alias target has no matching record type"));
        }
        if kind != RecordType::CNAME
            && let Some(cname) = owned.iter().find(|r| r["Type"] == "CNAME")
        {
            if let Some(alias) = cname.get("AliasTarget") {
                self.alias(name, RecordType::CNAME, alias, response, depth)?;
            } else {
                response.answers.extend(wire_record(name, cname)?);
            }
            if let Some(answer) = response.answers.last() {
                observe(cname, answer.ttl);
            }
            let target = match response.answers.last().map(|record| &record.data) {
                Some(RData::CNAME(c)) => c.0.clone(),
                _ => return Err(Error::internal("Invalid CNAME")),
            };
            self.resolve(&target, kind, Scope::Normal, response, depth + 1)?;
            return Ok(());
        }
        if !exists(&query) && owned.is_empty() {
            // Only NXDOMAIN retries public DNS. A CNAME target starts a fresh VPC lookup.
            if fallback {
                return self.resolve(name, kind, Scope::Public, response, depth);
            }
            response.metadata.response_code = ResponseCode::NXDomain;
        }
        self.negative(&zone, &records, response)
    }
}
pub(super) fn test_answer(db: &Connection, ctx: &Context, query: &Value) -> Result<Value, Error> {
    let identifier = required(query, "hostedzoneid")?;
    let (zone, internal) = load(db, ctx, identifier)?;
    if zone["Config"]["PrivateZone"] == true {
        return Err(invalid("TestDNSAnswer supports only public hosted zones"));
    }
    let address = |key| required(query, key)?.parse::<std::net::IpAddr>()
        .map_err(|_| invalid("Invalid DNS source address"));
    let mut subnet = query.get("resolverip").map(|_| address("resolverip").map(ipnet::IpNet::from)).transpose()?;
    if query.get("edns0clientsubnetip").is_some() || query.get("edns0clientsubnetmask").is_some() {
        let ip = address("edns0clientsubnetip")?;
        let mask = integer(query, "edns0clientsubnetmask", if ip.is_ipv4() {24} else {64}, 128)?;
        subnet = Some(ipnet::IpNet::new(ip, mask as u8).map_err(|_| invalid("Invalid EDNS subnet mask"))?.trunc());
    }
    let name = dns_name(required(query, "recordname")?)?;
    let zone_name = required(&zone, "Name")?;
    if name != zone_name && !name.ends_with(&format!(".{zone_name}")) {
        return Err(invalid("RecordName must belong to the hosted zone"));
    }
    let kind = RecordType::from_str(required(query, "recordtype")?)
        .map_err(|_| invalid("Invalid RecordType"))?;
    if !matches!(
        kind,
        RecordType::SOA
            | RecordType::A
            | RecordType::TXT
            | RecordType::NS
            | RecordType::CNAME
            | RecordType::MX
            | RecordType::NAPTR
            | RecordType::PTR
            | RecordType::SRV
            | RecordType::AAAA
            | RecordType::CAA
            | RecordType::DS
            | RecordType::TLSA
            | RecordType::SSHFP
            | RecordType::SVCB
            | RecordType::HTTPS
    ) {
        return Err(invalid("Invalid RecordType"));
    }
    let resolver = Resolver {
        #[cfg(feature = "logs")]
        first_public_zone: Default::default(),
        origin: Default::default(),
        elb_health: Default::default(),
        db,
        account: &ctx.account,
        region: &ctx.region,
        vpc: None,
        private_zones: false,
        subnet,
    };
    let mut response = Message::new(
        0,
        hickory_proto::op::MessageType::Response,
        hickory_proto::op::OpCode::Query,
    );
    resolver.resolve(
        &Name::from_ascii(&name).map_err(|_| invalid("Invalid record name"))?,
        kind,
        Scope::Zone(id(identifier)),
        &mut response,
        0,
    )?;
    let code = match response.metadata.response_code {
        ResponseCode::NoError => "NOERROR",
        ResponseCode::NXDomain => "NXDOMAIN",
        ResponseCode::Refused => "REFUSED",
        _ => "SERVFAIL",
    };
    Ok(
        json!({"Nameserver":internal["DelegationSet"]["NameServers"][0],"RecordName":name,"RecordType":kind.to_string(),"RecordData":response.answers.iter().map(|r|r.data.to_string()).collect::<Vec<_>>(),"ResponseCode":code,"Protocol":"UDP"}),
    )
}

pub(crate) fn lookup(
    tcp: bool,
    db: &Connection,
    account: &str,
    vpc: Option<&(String, String)>,
    private_zones: bool,
    request: &Message,
    response: &mut Message,
) -> Result<(), Error> {
    use hickory_proto::rr::rdata::opt::{EdnsCode, EdnsOption};
    let subnet = match request.edns.as_ref().and_then(|edns| edns.option(EdnsCode::Subnet)) {
        Some(EdnsOption::Subnet(client)) => Some(ipnet::IpNet::new(client.addr(), client.source_prefix())
            .map_err(|_| invalid("Invalid DNS client subnet"))?.trunc()),
        _ => None,
    };
    let resolver = Resolver {
        #[cfg(feature = "logs")]
        first_public_zone: Default::default(),
        origin: Default::default(),
        elb_health: Default::default(),
        db,
        subnet,
        region: vpc.map_or("us-east-1", |(region, _)| region.as_str()),
        account,
        vpc,
        private_zones,
    };
    let query = &request.queries[0];
    let result = resolver.resolve(&query.name, query.query_type, Scope::Normal, response, 0);
    #[cfg(feature = "logs")]
    if let Some((zone, owner)) = resolver.first_public_zone.get() {
        let mut query = query.clone();
        query.name = owner.clone();
        let code = if result.is_err() { ResponseCode::ServFail } else { response.metadata.response_code };
        if let Err(error) = query_logs::record(db, account, zone, &query, code, tcp, subnet) {
            tracing::debug!(%error, "DNS query log delivery failed");
        }
    }
    #[cfg(not(feature = "logs"))]
    let _ = tcp;
    result
}

pub(crate) fn selected_zone(
    db: &Connection,
    account: &str,
    vpc: Option<&(String, String)>,
    private_zones: bool,
    name: &str,
    kind: RecordType,
    forced: Option<&str>,
) -> Result<Option<(String, String, Value)>, Error> {
    let mut zones = vec![];
    for (id, zone, doc) in visible_zones(db, account, vpc)? {
        if (private_zones || doc["Config"]["PrivateZone"] != true)
            // A DS RRset belongs to the parent, even if this process hosts the child.
            && (kind != RecordType::DS || name != zone || forced.is_some())
            && (name == zone || name.ends_with(&format!(".{zone}")))
            && forced.is_none_or(|f| f == id)
        {
            zones.push((id, zone, doc))
        }
    }
    zones.sort_by_key(|(_, name, doc)| {
        (
            std::cmp::Reverse(vpc.is_some() && doc["Config"]["PrivateZone"] == true),
            std::cmp::Reverse(name.len()),
            std::cmp::Reverse(doc["Config"]["PrivateZone"] == true),
        )
    });
    let Some((_, name, doc)) = zones.first() else {
        return Ok(None);
    };
    if zones.iter().skip(1).any(|(_, other, private)| {
        other == name && private["Config"]["PrivateZone"] == doc["Config"]["PrivateZone"]
    }) {
        return Err(Error::internal("DNS zone selection is ambiguous"));
    }
    Ok(zones.into_iter().next())
}

/// Internal authoritative DNS, scoped by the caller account and explicit VPC.
#[cfg(feature = "discovery")]
pub fn service(store: &Store, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let vpc = required(input, "VpcId")?;
    if vpc
        .strip_prefix("vpc-")
        .is_none_or(|v| !matches!(v.len(), 8 | 17) || !v.bytes().all(|b| b.is_ascii_hexdigit()))
    {
        return Err(invalid("Invalid VPC ID"));
    }
    let scope = (ctx.region.clone(), vpc.to_owned());
    let db = store.lock()?;
    match action {
        "GetVpcDnsZones" => Ok(
            json!({"Zones":visible_zones(&db,&ctx.account,Some(&scope))?.into_iter().map(|(_,name,doc)| json!({"Name":name,"PrivateZone":doc["Config"]["PrivateZone"]})).collect::<Vec<_>>()}),
        ),
        "ResolveVpcDns" => {
            let private_zones = input
                .get("PrivateZones")
                .map(|value| {
                    value
                        .as_bool()
                        .ok_or_else(|| invalid("PrivateZones must be a boolean"))
                })
                .transpose()?
                .unwrap_or(true);
            let packet: Vec<u8> = serde_json::from_value(input["Packet"].clone())
                .map_err(|_| invalid("Invalid DNS packet"))?;
            if packet.len() > 65535 {
                return Err(invalid("DNS packet exceeds 65535 bytes"));
            }
            let request = Message::from_vec(&packet).map_err(|_| invalid("Invalid DNS packet"))?;
            let zone = if request.queries.len() == 1 {
                selected_zone(
                    &db,
                    &ctx.account,
                    Some(&scope),
                    private_zones,
                    &request.queries[0].name.to_ascii().to_ascii_lowercase(),
                    request.queries[0].query_type,
                    None,
                )?
            } else {
                None
            };
            let response = crate::dns::answer_db(
                &db,
                &ctx.account,
                Some(&scope),
                private_zones,
                &packet,
                true,
            )
            .ok_or_else(|| invalid("DNS packet is not a query"))?;
            Ok(
                json!({"Packet":response,"Zone":zone.map(|(_,name,doc)| json!({"Name":name,"PrivateZone":doc["Config"]["PrivateZone"]}))}),
            )
        }
        _ => Err(Error::unsupported(action)),
    }
}

#[cfg(all(test, feature = "discovery"))]
mod tests {
    use super::*;
    use hickory_proto::op::{MessageType, OpCode};

    #[tokio::test]
    async fn embedded_router_serves_discovered_dns_from_live_records() {
        let directory = std::env::current_dir()
            .unwrap()
            .join(".work")
            .join(format!("embedded-route53-dns-{}", uuid::Uuid::new_v4()));
        let router = super::super::router(directory.join("state.sqlite")).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let worker = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let response = client.post(format!("{endpoint}/2013-04-01/hostedzone"))
            .body("<CreateHostedZoneRequest><Name>embedded.test</Name><CallerReference>embedded</CallerReference></CreateHostedZoneRequest>")
            .send().await.unwrap();
        assert!(response.status().is_success());
        let text = response.text().await.unwrap();
        let xml = roxmltree::Document::parse(&text).unwrap();
        let zone = xml
            .descendants()
            .find(|v| v.has_tag_name("HostedZone"))
            .unwrap()
            .children()
            .find(|v| v.has_tag_name("Id"))
            .unwrap()
            .text()
            .unwrap();
        let response = client.post(format!("{endpoint}/2013-04-01{zone}/rrset"))
            .body("<ChangeResourceRecordSetsRequest><ChangeBatch><Changes><Change><Action>CREATE</Action><ResourceRecordSet><Name>app.embedded.test</Name><Type>A</Type><TTL>30</TTL><ResourceRecords><ResourceRecord><Value>192.0.2.80</Value></ResourceRecord></ResourceRecords></ResourceRecordSet></Change></Changes></ChangeBatch></ChangeResourceRecordSetsRequest>")
            .send().await.unwrap();
        assert!(
            response.status().is_success(),
            "{}",
            response.text().await.unwrap()
        );
        let path = directory.join("endpoints.json");
        std::fs::write(&path, json!({"services":{"route53":endpoint}}).to_string()).unwrap();
        let discovery = crate::discovery::Discovery::new(path).unwrap();
        let context = Context {
            account: "000000000000".into(),
            region: "us-east-1".into(),
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let mut query = Message::new(42, MessageType::Query, OpCode::Query);
        query.queries.push(hickory_proto::op::Query::query(
            Name::from_ascii("app.embedded.test.").unwrap(),
            RecordType::A,
        ));
        let response = discovery
            .json(
                &context,
                "route53",
                "AwsEmulatedRoute53.ResolveVpcDns",
                &json!({"VpcId":"vpc-00000000000000001","Packet":query.to_vec().unwrap()}),
            )
            .await
            .unwrap();
        assert_eq!(
            response["Zone"],
            json!({"Name":"embedded.test.","PrivateZone":false})
        );
        let bytes: Vec<u8> = serde_json::from_value(response["Packet"].clone()).unwrap();
        let reply = Message::from_vec(&bytes).unwrap();
        assert_eq!(reply.metadata.id, 42);
        assert_eq!(
            reply.answers[0].data,
            RData::A(A("192.0.2.80".parse().unwrap()))
        );
        assert_eq!(reply.answers[0].ttl, 30);
        worker.abort();
        let _ = worker.await;
        drop(discovery);
        drop(client);
        std::fs::remove_dir_all(directory).unwrap();
    }
}
