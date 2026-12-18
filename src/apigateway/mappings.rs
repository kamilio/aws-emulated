use super::*;

fn output(value: &Value) -> Value {
    json!({
        "basePath": value["apiMappingKey"].as_str().filter(|v| !v.is_empty()).unwrap_or("(none)"),
        "restApiId": value["apiId"],
        "stage": value["stage"].as_str().filter(|v| !v.is_empty()).unwrap_or("(none)")
    })
}

fn key(value: &str) -> &str {
    if value == "(none)" { "" } else { value }
}

pub(super) fn control(
    db: &Connection,
    ctx: &Context,
    method: &Method,
    uri: &Uri,
    p: &[&str],
    input: &Value,
) -> Result<(StatusCode, Value), Error> {
    if !(3..=4).contains(&p.len()) {
        return Err(missing());
    }
    let domain = p[1];
    let domain_value = domains::load(db, ctx, domain)?;
    if domain_value["domainNameConfigurations"]
        .as_array()
        .is_none_or(|configs| {
            configs.is_empty()
                || configs
                    .iter()
                    .any(|v| !matches!(v["endpointType"].as_str(), Some("EDGE" | "REGIONAL")))
        })
        || input.get("domainNameId").is_some()
        || url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
            .any(|(name, _)| name == "domainNameId")
    {
        return Err(Error::unsupported("Private domain base path mappings"));
    }
    let mut stmt = db.prepare(
        "SELECT document FROM rest_gateway_mappings WHERE account=?1 AND region=?2 AND domain=?3 ORDER BY id",
    )?;
    let entries = stmt
        .query_map(params![ctx.account, ctx.region, domain], |row| {
            row.get::<_, String>(0)
        })?
        .map(|row| Ok(serde_json::from_str::<Value>(&row?)?))
        .collect::<Result<Vec<_>, Error>>()?;
    if p.len() == 3 && *method == Method::GET {
        return Ok((
            StatusCode::OK,
            page_by(ctx, uri, entries.iter().map(output).collect(), "basePath")?,
        ));
    }
    let create = p.len() == 3 && *method == Method::POST;
    let mut value = if create {
        let mut value = json!({"apiMappingId":id(),"apiMappingKey":"","stage":""});
        value["apiId"] = json!(required(input, "restApiId")?);
        for (source, target) in [("basePath", "apiMappingKey"), ("stage", "stage")] {
            if let Some(field) = input.get(source) {
                value[target] = json!(key(field
                    .as_str()
                    .ok_or_else(|| invalid(format!("Invalid {source}")))?));
            }
        }
        value
    } else {
        let path = key(p.get(3).ok_or_else(missing)?);
        entries
            .iter()
            .find(|v| v["apiMappingKey"] == path)
            .cloned()
            .ok_or_else(missing)?
    };
    if !create {
        match *method {
            Method::GET => return Ok((StatusCode::OK, output(&value))),
            Method::DELETE => {
                db.execute(
                    "DELETE FROM rest_gateway_mappings WHERE account=?1 AND region=?2 AND domain=?3 AND id=?4",
                    params![ctx.account, ctx.region, domain, required(&value, "apiMappingId")?],
                )?;
                return Ok((StatusCode::ACCEPTED, json!({})));
            }
            Method::PATCH => {
                for op in input["patchOperations"]
                    .as_array()
                    .ok_or_else(|| invalid("patchOperations is required"))?
                {
                    if op["op"] != "replace" {
                        return Err(invalid(
                            "Base path mappings support only replace operations",
                        ));
                    }
                    let target = match required(op, "path")? {
                        "/basepath" | "/basePath" => "apiMappingKey",
                        "/restapiId" => "apiId",
                        "/stage" => "stage",
                        _ => return Err(invalid("Invalid base path mapping patch path")),
                    };
                    let field = op["value"]
                        .as_str()
                        .ok_or_else(|| invalid("Patch value must be a string"))?;
                    value[target] = json!(if target == "apiId" { field } else { key(field) });
                }
            }
            _ => return Err(Error::unsupported("Base path mapping operation")),
        }
    }
    let aid = required(&value, "apiId")?;
    api(db, ctx, aid).map_err(|_| invalid("Invalid REST API identifier specified"))?;
    let stage = value["stage"].as_str().expect("stage");
    if !stage.is_empty() {
        resource(db, aid, "stages", stage)
            .map_err(|_| invalid("Invalid stage identifier specified"))?;
    }
    let path = value["apiMappingKey"].as_str().expect("base path");
    if path.len() > 300
        || !path
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"$-_.+!*'()".contains(&c))
    {
        return Err(invalid("Invalid base path"));
    }
    let exists: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM gateway_mappings WHERE account=?1 AND region=?2 AND domain=?3 AND json_extract(document,'$.apiMappingKey')=?4 AND (rest=0 OR id<>?5))",
        params![ctx.account, ctx.region, domain, path, required(&value, "apiMappingId")?],
        |row| row.get(0),
    )?;
    if exists {
        return Err(conflict("Base path already exists for this domain name"));
    }
    db.execute(
        "INSERT INTO rest_gateway_mappings(account,region,domain,id,api,document) VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(account,region,domain,id) DO UPDATE SET api=excluded.api,document=excluded.document",
        params![ctx.account, ctx.region, domain, required(&value, "apiMappingId")?, aid, value.to_string()],
    )?;
    Ok((
        if create {
            StatusCode::CREATED
        } else {
            StatusCode::OK
        },
        output(&value),
    ))
}
