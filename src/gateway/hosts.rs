use super::*;

pub(super) fn hostname(headers: &HeaderMap) -> Option<&str> {
    let host = headers
        .get("host")?
        .to_str()
        .ok()?
        .split(':')
        .next()?
        .trim_end_matches('.');
    (host.contains('.') && host.parse::<std::net::Ipv4Addr>().is_err()).then_some(host)
}

fn wildcard(host: &str) -> String {
    format!("*.{}", host.split_once('.').expect("domain").1)
}

/// Match only configured hosts on the shared listener.
pub fn is_custom_domain(store: &Store, headers: &HeaderMap) -> Result<bool, Error> {
    let Some(host) = hostname(headers) else {
        return Ok(false);
    };
    let db = store.lock()?;
    let found = db
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM apigateway_domains WHERE name COLLATE NOCASE IN (?1,?2))",
        )?
        .query_row(params![host, wildcard(host)], |row| row.get(0))?;
    Ok(found)
}

fn domain_scope(db: &Connection, host: &str) -> Result<(String, String, String, String), Error> {
    let mut stmt = db.prepare_cached(
        "SELECT account,region,name,json_extract(document,'$.routingMode') FROM apigateway_domains
         WHERE name COLLATE NOCASE IN (?1,?2) ORDER BY name=?1 COLLATE NOCASE DESC LIMIT 2",
    )?;
    let mut matches = stmt.query(params![host, wildcard(host)])?;
    let row = matches.next()?.ok_or_else(missing)?;
    let domain: String = row.get(2)?;
    let mode: String = row.get(3)?;
    let account: String = row.get(0)?;
    let region: String = row.get(1)?;
    if let Some(other) = matches.next()?
        && domain.eq_ignore_ascii_case(&other.get::<_, String>(2)?)
    {
        return Err(conflict(
            "Ambiguous domain across local accounts or regions",
        ));
    }
    Ok((account, region, domain, mode))
}

pub fn routing_rule(
    store: &Store,
    headers: &HeaderMap,
    path: &str,
) -> Result<Option<(String, String, String)>, Error> {
    let db = store.lock()?;
    let (account, region, domain, mode) =
        domain_scope(&db, hostname(headers).ok_or_else(missing)?)?;
    if mode != "API_MAPPING_ONLY" {
        let mut stmt = db.prepare_cached(
        "SELECT document FROM apigateway_routing_rules WHERE account=?1 AND region=?2 AND domain=?3 ORDER BY priority",
    )?;
        let mut rows = stmt.query(params![account, region, domain])?;
        while let Some(row) = rows.next()? {
            let rule: Value =
                serde_json::from_str(row.get_ref(0)?.as_str().map_err(|_| missing())?)?;
            let action = &rule["actions"][0]["invokeApi"];
            if let Some(path) = conditions::matches(
                &rule["conditions"],
                headers,
                path,
                action["stripBasePath"] == true,
            ) {
                return Ok(Some((
                    required(action, "apiId")?.to_owned(),
                    required(action, "stage")?.to_owned(),
                    path.to_owned(),
                )));
            }
        }
        if mode == "ROUTING_RULE_ONLY" {
            let mut error = Error::new("ForbiddenException", "Forbidden");
            error.status = StatusCode::FORBIDDEN;
            return Err(error);
        }
    }
    let Some((rest, api, stage, route)) = mapping(&db, &account, &region, &domain, path)? else {
        return Ok(None);
    };
    if rest {
        Ok(Some((api, stage, route)))
    } else {
        Ok(None)
    }
}

#[cfg(feature = "apigatewayv2")]
pub(super) fn resolve(
    db: &Connection,
    host: &str,
    path: &str,
) -> Result<(String, String, String), Error> {
    let (account, region, domain, _) = domain_scope(db, host)?;
    match mapping(db, &account, &region, &domain, path)? {
        Some((false, api, stage, route)) => Ok((api, stage, route)),
        _ => Err(missing()),
    }
}

fn mapping(
    db: &Connection,
    account: &str,
    region: &str,
    domain: &str,
    path: &str,
) -> Result<Option<(bool, String, String, String)>, Error> {
    // Multi-level domains use longest prefix. Single-level domains require a segment boundary.
    let path = path.strip_prefix('/').unwrap_or(path);
    let row:Option<(bool,String,String,String)> = db.prepare_cached(
        "WITH mappings AS (
           SELECT rest,api, json_extract(document,'$.stage') AS stage, json_extract(document,'$.apiMappingKey') AS key
           FROM gateway_mappings WHERE account=?1 AND region=?2 AND domain=?3
         )
         SELECT rest,api,stage,key FROM mappings
         WHERE key='' OR ?4=key OR instr(?4,key||'/')=1
           OR (instr(?4,key)=1 AND EXISTS(SELECT 1 FROM mappings WHERE instr(key,'/')>0))
         ORDER BY length(key) DESC LIMIT 1"
    )?.query_row(params![account,region,domain,path],|row|Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?)))
       .optional()?;
    let Some((rest, api, stage, key)) = row else {
        return Ok(None);
    };
    let tail = &path[key.len()..];
    let route = if tail.starts_with('/') {
        tail.to_owned()
    } else {
        format!("/{tail}")
    };
    if rest && stage.is_empty() {
        let raw = route.trim_start_matches('/');
        let (stage, tail) = raw.split_once('/').unwrap_or((raw, ""));
        return Ok(Some((true, api, stage.to_owned(), format!("/{tail}"))));
    }
    Ok(Some((rest, api, stage, route)))
}
