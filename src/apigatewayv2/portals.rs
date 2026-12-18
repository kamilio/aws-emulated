use super::*;

mod lifecycle;
mod products;

pub(super) fn load(
    db: &Connection,
    ctx: &Context,
    kind: &str,
    parent: &str,
    id: &str,
) -> Result<Value, Error> {
    let doc: String = db
        .query_row(
            "SELECT document FROM apigateway_portal_resources
        WHERE account=?1 AND region=?2 AND kind=?3 AND parent=?4 AND id=?5",
            params![ctx.account, ctx.region, kind, parent, id],
            |r| r.get(0),
        )
        .optional()?
        .ok_or_else(missing)?;
    Ok(serde_json::from_str(&doc)?)
}

pub(super) fn save(
    db: &Connection,
    ctx: &Context,
    kind: &str,
    parent: &str,
    id: &str,
    value: &Value,
) -> Result<(), Error> {
    db.execute(
        "INSERT INTO apigateway_portal_resources(account,region,kind,parent,id,document)
        VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(account,region,kind,parent,id)
        DO UPDATE SET document=excluded.document",
        params![ctx.account, ctx.region, kind, parent, id, value.to_string()],
    )?;
    Ok(())
}

fn list(
    db: &Connection,
    ctx: &Context,
    kind: &str,
    parent: &str,
) -> Result<Vec<(String, Value)>, Error> {
    let mut stmt = db.prepare(
        "SELECT id,document FROM apigateway_portal_resources
        WHERE account=?1 AND region=?2 AND kind=?3 AND parent=?4 ORDER BY id",
    )?;
    stmt.query_map(params![ctx.account, ctx.region, kind, parent], |r| {
        Ok((r.get(0)?, r.get::<_, String>(1)?))
    })?
    .map(|row| {
        let (id, doc) = row?;
        Ok((id, serde_json::from_str(&doc)?))
    })
    .collect()
}

fn delete(
    db: &Connection,
    ctx: &Context,
    kind: &str,
    parent: &str,
    id: &str,
    value: &Value,
) -> Result<(), Error> {
    if !parent.is_empty() {
        let mut product = load(db, ctx, "portalproducts", "", parent)?;
        let order = &mut product["displayOrder"];
        if kind == "productpages" {
            let arn = &value["productPageArn"];
            if order["overviewPageArn"] == *arn {
                order.as_object_mut().unwrap().remove("overviewPageArn");
            }
            if let Some(pages) = order
                .get_mut("productPageArns")
                .and_then(Value::as_array_mut)
            {
                pages.retain(|page| page != arn);
            }
        } else if let Some(sections) = order.get_mut("contents").and_then(Value::as_array_mut) {
            for section in sections {
                if let Some(pages) = section["productRestEndpointPageArns"].as_array_mut() {
                    pages.retain(|page| page != &value["productRestEndpointPageArn"]);
                }
            }
        }
        save(db, ctx, "portalproducts", "", parent, &product)?;
    }
    if kind == "portalproducts" {
        let linked: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM apigateway_portal_resources p,
            json_each(p.document,'$.includedPortalProductArns') a
            WHERE p.account=?1 AND p.region=?2 AND p.kind='portals' AND a.value=?3)",
            params![ctx.account, ctx.region, value["portalProductArn"].as_str()],
            |r| r.get(0),
        )?;
        if linked {
            return Err(conflict("The product is included in a portal"));
        }
        db.execute(
            "DELETE FROM apigateway_portal_resources WHERE account=?1 AND region=?2 AND parent=?3",
            params![ctx.account, ctx.region, id],
        )?;
    }
    db.execute("DELETE FROM apigateway_portal_resources WHERE account=?1 AND region=?2 AND kind=?3 AND parent=?4 AND id=?5",
        params![ctx.account,ctx.region,kind,parent,id])?;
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
    let query = url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
        .collect::<std::collections::BTreeMap<_, _>>();
    if query
        .get("resourceOwnerAccountId")
        .is_some_and(|account| account.as_ref() != ctx.account)
    {
        return Err(missing());
    }
    if let [collection, resource, op] = path
        && collection == "portals"
    {
        let action = match (method.as_str(), op.as_str()) {
            ("POST", "preview" | "publish") => op.as_str(),
            ("DELETE", "publish") => "disable",
            _ => return Err(missing()),
        };
        let mut value = load(db, ctx, collection, "", resource)?;
        lifecycle::action(&mut value, input, action)?;
        save(db, ctx, collection, "", resource, &value)?;
        return Ok((
            if action == "disable" {
                StatusCode::NO_CONTENT
            } else {
                StatusCode::ACCEPTED
            },
            json!({}),
        ));
    }
    let (kind, parent, resource) = match path {
        [kind] | [kind, _] => (kind.as_str(), "", path.get(1)),
        [group, parent, kind] | [group, parent, kind, _]
            if group == "portalproducts"
                && matches!(kind.as_str(), "productpages" | "productrestendpointpages") =>
        {
            load(db, ctx, group, "", parent)?;
            (kind.as_str(), parent.as_str(), path.get(3))
        }
        _ => return Err(Error::unsupported("API Gateway portal resource path")),
    };
    if resource.is_none() && method == Method::GET {
        let mut rows = list(db, ctx, kind, parent)?;
        if kind == "portalproducts"
            && query
                .get("resourceOwner")
                .is_some_and(|owner| owner.as_ref() == "OTHER_ACCOUNTS")
        {
            rows.clear();
        }
        if kind != "portals" {
            for (_, value) in &mut rows {
                products::project(kind, value, true, false);
            }
        }
        return Ok((StatusCode::OK, control::page(ctx, uri, rows)?));
    }
    let create = resource.is_none();
    let (resource, mut value) = if let Some(resource) = resource {
        let mut value = load(db, ctx, kind, parent, resource)?;
        match method.as_str() {
            "GET" => {
                if kind != "portals" {
                    products::project(
                        kind,
                        &mut value,
                        false,
                        query
                            .get("includeRawDisplayContent")
                            .is_some_and(|v| v == "true"),
                    );
                }
                return Ok((StatusCode::OK, value));
            }
            "DELETE" => {
                delete(db, ctx, kind, parent, resource, &value)?;
                return Ok((StatusCode::NO_CONTENT, Value::Null));
            }
            "PATCH" => (resource.clone(), value),
            _ => return Err(missing()),
        }
    } else {
        if method != Method::POST {
            return Err(missing());
        }
        let resource = id();
        let field = match kind {
            "portals" => "portal",
            "portalproducts" => "portalProduct",
            "productpages" => "productPage",
            "productrestendpointpages" => "productRestEndpointPage",
            _ => return Err(missing()),
        };
        let arn = format!(
            "arn:{}:apigateway:{}:{}:/{}/{}",
            ctx.partition(),
            ctx.region,
            ctx.account,
            path.join("/"),
            resource
        );
        let mut value = json!({});
        value[format!("{field}Id")] = json!(resource);
        value[format!("{field}Arn")] = json!(arn);
        if parent.is_empty() {
            value["tags"] = json!({});
        }
        (resource, value)
    };
    if kind == "portals" {
        let mut allowed = vec![
            "authorization",
            "endpointConfiguration",
            "includedPortalProductArns",
            "logoUri",
            "portalContent",
            "rumAppMonitorName",
        ];
        if create {
            allowed.push("tags");
        }
        fields(input, &allowed)?;
    }
    control::merge(&mut value, input);
    if parent.is_empty() {
        validation::tags(&value["tags"])?;
    }
    value["lastModified"] = json!(now());
    if kind == "portals" {
        lifecycle::validate(db, ctx, &mut value, input, create)?;
    } else {
        products::validate(db, ctx, kind, parent, &mut value, input, create)?;
    }
    save(db, ctx, kind, parent, &resource, &value)?;
    if kind != "portals" {
        products::project(kind, &mut value, false, false);
    }
    Ok((
        if create {
            StatusCode::CREATED
        } else {
            StatusCode::OK
        },
        value,
    ))
}
fn text_field(
    value: &Value,
    key: &str,
    min: usize,
    max: usize,
    required: bool,
) -> Result<(), Error> {
    match value.get(key) {
        Some(v)
            if v.as_str()
                .is_some_and(|s| (min..=max).contains(&s.chars().count())) =>
        {
            Ok(())
        }
        None if !required => Ok(()),
        _ => Err(invalid(format!(
            "{key} must be a string of length {min} to {max}"
        ))),
    }
}

fn fields(value: &Value, allowed: &[&str]) -> Result<(), Error> {
    let object = value
        .as_object()
        .ok_or_else(|| invalid("Expected an object"))?;
    for key in object.keys() {
        if !allowed.contains(&key.as_str()) {
            return Err(invalid(format!("Unknown field: {key}")));
        }
    }
    Ok(())
}
