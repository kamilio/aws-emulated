use super::*;

fn missing() -> Error {
    error(
        "EntityNotFound",
        "Unknown connection group",
        StatusCode::NOT_FOUND,
    )
}

fn configure(db: &Connection, ctx: &Context, doc: &mut Value, input: &Value) -> Result<(), Error> {
    for field in ["Enabled", "Ipv6Enabled"] {
        if let Some(value) = input.get(field) {
            doc[field] = json!(boolean(value)?);
        }
    }
    if let Some(list) = input.get("AnycastIpListId") {
        if list == "" {
            doc.as_object_mut().unwrap().remove("AnycastIpListId");
        } else {
            anycast::check(db, ctx, required(input, "AnycastIpListId")?)?;
            doc["AnycastIpListId"] = list.clone();
        }
    }
    doc["LastModifiedTime"] = json!(now());
    Ok(())
}

fn output(mut doc: Value, version: String, tags: &Value) -> Output {
    doc["Tags"] = control::tag_list(tags);
    Output::new("ConnectionGroup", doc).version(version)
}

fn list(db: &Connection, ctx: &Context, input: &Value) -> Result<Output, Error> {
    let filter = input
        .get("AssociationFilter")
        .map(|v| required(v, "AnycastIpListId"))
        .transpose()?;
    if let Some(id) = filter {
        anycast::check(db, ctx, id)?;
    }
    let max = control::page_size(input)?;
    let marker = text(input, "Marker");
    let mut stmt = db.prepare("SELECT id,document,etag FROM cloudfront_connection_groups
        WHERE partition=?1 AND account=?2 AND (?3 IS NULL OR json_extract(document,'$.AnycastIpListId')=?3)
        AND id>=?4 ORDER BY id LIMIT ?5")?;
    let mut rows = stmt.query(params![
        ctx.partition(),
        ctx.account,
        filter,
        marker,
        max as i64 + 2
    ])?;
    let result = control::summary_page(&mut rows, marker, max, "ConnectionGroups")?;
    Ok(Output::new("ListConnectionGroupsResult", result))
}

pub(super) fn default_id(db: &Connection, ctx: &Context) -> Result<String, Error> {
    if let Some(id)=db.query_row("SELECT id FROM cloudfront_connection_groups WHERE partition=?1 AND account=?2 AND json_extract(document,'$.IsDefault')=1",
        params![ctx.partition(),ctx.account],|r|r.get(0)).optional()? {
        return Ok(id);
    }
    let out = create(db, ctx, &json!({"Name":identifier("default-")}), true)?;
    Ok(required(&out.value, "Id")?.to_owned())
}

fn create(db: &Connection, ctx: &Context, input: &Value, default: bool) -> Result<Output, Error> {
    let name = required(input, "Name")?;
    if name.trim().is_empty() || name.chars().any(char::is_control) {
        return Err(invalid("Invalid connection group name"));
    }
    let id = identifier("CG");
    let domain = if ctx.partition() == "aws-cn" {
        "cloudfront.cn"
    } else {
        "cloudfront.net"
    };
    let endpoint = format!("{}.{}", identifier("D").to_ascii_lowercase(), domain);
    let arn = format!(
        "arn:{}:cloudfront::{}:connection-group/{id}",
        ctx.partition(),
        ctx.account
    );
    let mut doc = json!({"Id":id,"Name":name,"Arn":arn,"RoutingEndpoint":endpoint,"Enabled":true,
                "Ipv6Enabled":true,"IsDefault":default,"Status":"Deployed","CreatedTime":now()});
    configure(db, ctx, &mut doc, input)?;
    let tags = control::tags(&input["Tags"])?;
    let version = etag();
    let inserted=db.execute("INSERT INTO cloudfront_connection_groups(partition,account,id,name,endpoint,document,etag,tags)
                VALUES(?1,?2,?3,?4,?5,?6,?7,?8) ON CONFLICT(partition,account,name) DO NOTHING",
                params![ctx.partition(),ctx.account,id,name,endpoint,doc.to_string(),version,tags.to_string()])?;
    if inserted == 0 {
        return Err(error(
            "EntityAlreadyExists",
            "Connection group name already exists",
            StatusCode::CONFLICT,
        ));
    }
    let mut out = output(doc, version, &tags);
    out.status = StatusCode::CREATED;
    Ok(out)
}

pub(super) fn dispatch(
    db: &Connection,
    ctx: &Context,
    method: &Method,
    path: &[&str],
    query: &Value,
    headers: &HeaderMap,
    input: &Value,
) -> Result<Output, Error> {
    let (key, endpoint) = match (method.as_str(), path) {
        ("POST", ["connection-groups"]) => return list(db, ctx, input),
        ("POST", ["connection-group"]) => {
            return create(db, ctx, input, false);
        }
        ("GET", ["connection-group"]) => (
            required(query, "RoutingEndpoint")?.to_ascii_lowercase(),
            true,
        ),
        ("GET" | "PUT" | "DELETE", ["connection-group", id]) => (
            percent_encoding::percent_decode_str(id)
                .decode_utf8()
                .map_err(|_| missing())?
                .into_owned(),
            false,
        ),
        _ => return Err(invalid("Invalid connection group operation")),
    };
    let arn_prefix = format!(
        "arn:{}:cloudfront::{}:connection-group/",
        ctx.partition(),
        ctx.account
    );
    let (lookup, key) = if endpoint {
        ("endpoint=?3", key.as_str())
    } else if method == Method::GET {
        match key.strip_prefix(&arn_prefix) {
            Some(id) => ("id=?3", id),
            None => ("(id=?3 OR name=?3)", key.as_str()),
        }
    } else {
        ("id=?3", key.as_str())
    };
    let (raw, version, tags) = db
        .query_row(
            &format!(
                "SELECT document,etag,tags FROM cloudfront_connection_groups
        WHERE partition=?1 AND account=?2 AND {lookup} ORDER BY id=?3 DESC LIMIT 1"
            ),
            params![ctx.partition(), ctx.account, key],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                ))
            },
        )
        .optional()?
        .ok_or_else(missing)?;
    let mut doc: Value = serde_json::from_str(&raw)?;
    if method == Method::GET {
        return Ok(output(doc, version, &serde_json::from_str(&tags)?));
    }
    control::check_match(headers, &version)?;
    if method == Method::DELETE {
        if doc["IsDefault"]==true || db.query_row("SELECT EXISTS(SELECT 1 FROM cloudfront_tenants WHERE partition=?1 AND account=?2 AND json_extract(document,'$.ConnectionGroupId')=?3)",params![ctx.partition(),ctx.account,key], |r|r.get::<_,bool>(0))? {
            return Err(error("CannotDeleteEntityWhileInUse","Default or associated connection group",StatusCode::CONFLICT));
        }
        if doc["Enabled"] == true {
            return Err(error(
                "ResourceNotDisabled",
                "Disable the connection group first",
                StatusCode::CONFLICT,
            ));
        }
        db.execute(
            "DELETE FROM cloudfront_connection_groups WHERE partition=?1 AND account=?2 AND id=?3",
            params![ctx.partition(), ctx.account, key],
        )?;
        return Ok(Output::empty(StatusCode::NO_CONTENT));
    }
    configure(db, ctx, &mut doc, input)?;
    let version = etag();
    db.execute("UPDATE cloudfront_connection_groups SET document=?1,etag=?2 WHERE partition=?3 AND account=?4 AND id=?5",params![doc.to_string(),version,ctx.partition(),ctx.account,key])?;
    Ok(output(doc, version, &serde_json::from_str(&tags)?))
}
