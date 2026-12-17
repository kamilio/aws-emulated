use super::*;

pub(super) fn load(db: &Connection, ctx: &Context, name: &str) -> Result<Value, Error> {
    let doc: Option<String> = db
        .query_row(
            "SELECT document FROM apigateway_domains WHERE account=?1 AND region=?2 AND name=?3",
            params![ctx.account, ctx.region, name],
            |r| r.get(0),
        )
        .optional()?;
    Ok(serde_json::from_str(&doc.ok_or_else(missing)?)?)
}

pub(super) fn save(db: &Connection, ctx: &Context, name: &str, value: &Value) -> Result<(), Error> {
    db.execute("INSERT INTO apigateway_domains(account,region,name,document) VALUES(?1,?2,?3,?4) ON CONFLICT(account,region,name) DO UPDATE SET document=excluded.document", params![ctx.account,ctx.region,name,value.to_string()])?;
    Ok(())
}

pub(super) fn dispatch(
    db: &Connection,
    ctx: &Context,
    method: &Method,
    uri: &Uri,
    path: &[String],
    input: &Value,
) -> Result<(StatusCode, Value), Error> {
    if path.len() == 2 {
        return match method.as_str() {
            "GET" => {
                let mut stmt = db.prepare("SELECT name,document FROM apigateway_domains WHERE account=?1 AND region=?2 ORDER BY name")?;
                let rows = stmt
                    .query_map(params![ctx.account, ctx.region], |r| {
                        Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
                    })?
                    .map(|row| {
                        let (id, doc) = row?;
                        Ok((id, serde_json::from_str(&doc)?))
                    })
                    .collect::<Result<Vec<_>, Error>>()?;
                Ok((StatusCode::OK, control::page(ctx, uri, rows)?))
            }
            "POST" => {
                let name = required(input, "domainName")?;
                if name.len() > 253
                    || !name.contains('.')
                    || !name
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || b"-.*".contains(&c))
                {
                    return Err(invalid("Invalid domain name"));
                }
                if load(db, ctx, name).is_ok() {
                    return Err(conflict("Domain name already exists"));
                }
                let mut value = json!({"domainName":name,"domainNameArn":format!("arn:{}:apigateway:{}::/domainnames/{name}",ctx.partition(),ctx.region),"apiMappingSelectionExpression":"$request.basepath","routingMode":"API_MAPPING_ONLY","tags":{}});
                patch(&mut value, input, true)?;
                save(db, ctx, name, &value)?;
                Ok((StatusCode::CREATED, value))
            }
            _ => Err(Error::unsupported(method.as_str())),
        };
    }
    let name = &path[2];
    let mut value = load(db, ctx, name)?;
    if path.len() > 3 {
        if path[3] == "routingrules" {
            return rules::dispatch(db, ctx, method, uri, path, input);
        }
        if path[3] != "apimappings" || path.len() > 5 {
            return Err(missing());
        }
        return mappings(db, ctx, method, uri, path, input);
    }
    match method.as_str() {
        "GET" => Ok((StatusCode::OK, value)),
        "PATCH" => {
            patch(&mut value, input, false)?;
            save(db, ctx, name, &value)?;
            Ok((StatusCode::OK, value))
        }
        "DELETE" => {
            db.execute(
                "DELETE FROM apigateway_domains WHERE account=?1 AND region=?2 AND name=?3",
                params![ctx.account, ctx.region, name],
            )?;
            Ok((StatusCode::NO_CONTENT, json!({})))
        }
        _ => Err(Error::unsupported(method.as_str())),
    }
}

fn patch(value: &mut Value, input: &Value, create: bool) -> Result<(), Error> {
    for (key, field) in input.as_object().expect("input") {
        match key.as_str() {
            "domainName" if create => {}
            "tags" if create => validation::tags(field)?,
            "domainNameConfigurations" => {
                if field
                    .as_array()
                    .is_none_or(|v| v.len() != 1 || !v[0].is_object())
                {
                    return Err(invalid("Exactly one domain name configuration is required"));
                }
            }
            "mutualTlsAuthentication" if field.is_object() => {}
            "routingMode"
                if matches!(
                    field.as_str(),
                    Some(
                        "API_MAPPING_ONLY" | "ROUTING_RULE_ONLY" | "ROUTING_RULE_THEN_API_MAPPING"
                    )
                ) => {}
            _ => return Err(invalid(format!("Invalid domain name field {key}"))),
        }
    }
    control::merge(value, input);
    Ok(())
}

fn rows(db: &Connection, ctx: &Context, domain: &str) -> Result<Vec<(String, Value)>, Error> {
    let mut stmt = db.prepare("SELECT id,document FROM apigateway_api_mappings WHERE account=?1 AND region=?2 AND domain=?3 ORDER BY id")?;
    stmt.query_map(params![ctx.account, ctx.region, domain], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
    })?
    .map(|row| {
        let (id, doc) = row?;
        Ok((id, serde_json::from_str(&doc)?))
    })
    .collect()
}

fn mappings(
    db: &Connection,
    ctx: &Context,
    method: &Method,
    uri: &Uri,
    path: &[String],
    input: &Value,
) -> Result<(StatusCode, Value), Error> {
    let domain = &path[2];
    let entries = rows(db, ctx, domain)?;
    if path.len() == 4 && *method == Method::GET {
        return Ok((StatusCode::OK, control::page(ctx, uri, entries)?));
    }
    let create = path.len() == 4 && *method == Method::POST;
    let id = if create {
        super::id()
    } else {
        path.get(4).ok_or_else(missing)?.clone()
    };
    let mut value = if create {
        json!({"apiMappingKey":""})
    } else {
        entries
            .iter()
            .find(|(key, _)| key == &id)
            .map(|(_, v)| v.clone())
            .ok_or_else(missing)?
    };
    if !create {
        match method.as_str() {
            "GET" => return Ok((StatusCode::OK, value)),
            "DELETE" => {
                db.execute("DELETE FROM apigateway_api_mappings WHERE account=?1 AND region=?2 AND domain=?3 AND id=?4",params![ctx.account,ctx.region,domain,id])?;
                return Ok((StatusCode::NO_CONTENT, json!({})));
            }
            "PATCH" => {}
            _ => return Err(Error::unsupported(method.as_str())),
        }
    }
    for (key, field) in input.as_object().expect("input") {
        if !matches!(key.as_str(), "apiId" | "apiMappingKey" | "stage") || !field.is_string() {
            return Err(invalid(format!("Invalid API mapping field {key}")));
        }
    }
    control::merge(&mut value, input);
    let api_id = required(&value, "apiId")?;
    api(db, ctx, api_id)?;
    resource(db, api_id, "stages", required(&value, "stage")?)?;
    let key = value["apiMappingKey"].as_str().expect("mapping key");
    if key.len() > 300
        || !key
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"$-_.+!*'()/".contains(&c))
    {
        return Err(invalid("Invalid API mapping key"));
    }
    if entries
        .iter()
        .any(|(other, v)| other != &id && v["apiMappingKey"] == key)
    {
        return Err(conflict("API mapping key already exists"));
    }
    value["apiMappingId"] = json!(id);
    db.execute("INSERT INTO apigateway_api_mappings(account,region,domain,id,api,document) VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(account,region,domain,id) DO UPDATE SET api=excluded.api,document=excluded.document",params![ctx.account,ctx.region,domain,id,value["apiId"].as_str().expect("API ID"),value.to_string()])?;
    Ok((
        if create {
            StatusCode::CREATED
        } else {
            StatusCode::OK
        },
        value,
    ))
}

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
    if mode == "API_MAPPING_ONLY" {
        return Ok(None);
    }
    let mut stmt = db.prepare_cached(
        "SELECT document FROM apigateway_routing_rules WHERE account=?1 AND region=?2 AND domain=?3 ORDER BY priority",
    )?;
    let mut rows = stmt.query(params![account, region, domain])?;
    while let Some(row) = rows.next()? {
        let rule: Value = serde_json::from_str(row.get_ref(0)?.as_str().map_err(|_| missing())?)?;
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
    Ok(None)
}

pub(super) fn resolve(
    db: &Connection,
    host: &str,
    path: &str,
) -> Result<(String, String, String), Error> {
    let (account, region, domain, _) = domain_scope(db, host)?;
    // Multi-level domains use longest prefix. Single-level domains require a segment boundary.
    let path = path.strip_prefix('/').unwrap_or(path);
    let (api, stage, key): (String,String,String) = db.prepare_cached(
        "WITH mappings AS (
           SELECT api, json_extract(document,'$.stage') AS stage, json_extract(document,'$.apiMappingKey') AS key
           FROM apigateway_api_mappings WHERE account=?1 AND region=?2 AND domain=?3
         )
         SELECT api,stage,key FROM mappings
         WHERE key='' OR ?4=key OR instr(?4,key||'/')=1
           OR (instr(?4,key)=1 AND EXISTS(SELECT 1 FROM mappings WHERE instr(key,'/')>0))
         ORDER BY length(key) DESC LIMIT 1"
    )?.query_row(params![account,region,domain,path],|row|Ok((row.get(0)?,row.get(1)?,row.get(2)?)))
       .optional()?.ok_or_else(missing)?;
    let tail = &path[key.len()..];
    let route = if tail.starts_with('/') {
        tail.to_owned()
    } else {
        format!("/{tail}")
    };
    Ok((api, stage, route))
}
