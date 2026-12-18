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
    let mut stmt = db.prepare("SELECT id,document FROM gateway_mappings WHERE account=?1 AND region=?2 AND domain=?3 ORDER BY id")?;
    stmt.query_map(params![ctx.account, ctx.region, domain], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
    })?
    .map(|row| {
        let (id, doc) = row?;
        Ok((id, serde_json::from_str(&doc)?))
    })
    .collect()
}

fn delete_mapping(db: &Connection, ctx: &Context, domain: &str, id: &str) -> Result<(), Error> {
    let rest: bool = db.query_row(
        "SELECT rest FROM gateway_mappings WHERE account=?1 AND region=?2 AND domain=?3 AND id=?4",
        params![ctx.account, ctx.region, domain, id],
        |r| r.get(0),
    )?;
    let table = if rest {
        "rest_gateway_mappings"
    } else {
        "apigateway_api_mappings"
    };
    db.execute(
        &format!("DELETE FROM {table} WHERE account=?1 AND region=?2 AND domain=?3 AND id=?4"),
        params![ctx.account, ctx.region, domain, id],
    )?;
    Ok(())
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
                delete_mapping(db, ctx, domain, &id)?;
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
    let stage = required(&value, "stage")?;
    let table = if rules::rest_stage(db, ctx, api_id, stage)? {
        "rest_gateway_mappings"
    } else {
        api(db, ctx, api_id)?;
        resource(db, api_id, "stages", stage)?;
        "apigateway_api_mappings"
    };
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
    if !create {
        delete_mapping(db, ctx, domain, &id)?;
    }
    db.execute(
        &format!(
            "INSERT INTO {table}(account,region,domain,id,api,document) VALUES(?1,?2,?3,?4,?5,?6)"
        ),
        params![
            ctx.account,
            ctx.region,
            domain,
            id,
            value["apiId"].as_str().expect("API ID"),
            value.to_string()
        ],
    )?;
    Ok((
        if create {
            StatusCode::CREATED
        } else {
            StatusCode::OK
        },
        value,
    ))
}
