use super::*;

pub(super) fn load(db: &Connection, ctx: &Context, id: &str) -> Result<(Value, String), Error> {
    let (document, version): (String, String) = db.query_row(
        "SELECT document,etag FROM cloudfront_vpc_origins WHERE partition=?1 AND account=?2 AND id=?3",
        params![ctx.partition(), ctx.account, id],
        |r| Ok((r.get(0)?, r.get(1)?)),
    ).optional()?.ok_or_else(|| error("EntityNotFound", "Unknown VPC origin", StatusCode::NOT_FOUND))?;
    Ok((serde_json::from_str(&document)?, version))
}

pub(super) fn check(db: &Connection, ctx: &Context, id: &str) -> Result<(), Error> {
    load(db, ctx, id).map(|_| ())
}

fn config(ctx: &Context, input: &Value) -> Result<Value, Error> {
    let name = required(input, "Name")?;
    if name.len() > 64
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_".contains(&b))
    {
        return Err(invalid("Invalid VPC origin name"));
    }
    let arn = required(input, "Arn")?;
    let parts: Vec<_> = arn.splitn(6, ':').collect();
    if parts.len() != 6
        || parts[0] != "arn"
        || parts[1] != ctx.partition()
        || parts[3].is_empty()
        || parts[4] != ctx.account
        || !match parts[2] {
            "ec2" => parts[5]
                .strip_prefix("instance/")
                .is_some_and(|s| s.starts_with("i-") && s.len() > 2 && !s.contains('/')),
            "elasticloadbalancing" => parts[5].strip_prefix("loadbalancer/").is_some_and(|s| {
                let segments: Vec<_> = s.split('/').collect();
                segments.len() == 3
                    && matches!(segments[0], "app" | "net")
                    && segments[1..].iter().all(|s| !s.is_empty())
            }),
            _ => false,
        }
    {
        return Err(invalid(
            "Arn must identify an EC2 instance, ALB, or NLB in this account and partition",
        ));
    }
    let mut config = input.clone();
    for port in ["HTTPPort", "HTTPSPort"] {
        let value = number(&input[port])
            .filter(|n| (1..=65535).contains(n))
            .ok_or_else(|| invalid(format!("{port} must be between 1 and 65535")))?;
        config[port] = json!(value);
    }
    if !matches!(
        required(input, "OriginProtocolPolicy")?,
        "http-only" | "https-only" | "match-viewer"
    ) {
        return Err(invalid("Invalid origin protocol policy"));
    }
    if let Some(protocols) = input.get("OriginSslProtocols") {
        control::quantity(protocols)?;
        if number(&protocols["Quantity"]).is_none()
            || items(protocols).is_empty()
            || items(protocols)
                .iter()
                .any(|p| !matches!(p.as_str(), Some("SSLv3" | "TLSv1" | "TLSv1.1" | "TLSv1.2")))
        {
            return Err(invalid("Invalid origin SSL protocols"));
        }
        config["OriginSslProtocols"]["Quantity"] = json!(items(protocols).len());
    }
    match input.get("IpAddressType").and_then(Value::as_str) {
        None if input.get("IpAddressType").is_none() => {
            config["IpAddressType"] = json!("ipv4");
        }
        Some("ipv4" | "dualstack") => {}
        _ => return Err(invalid("Invalid VPC origin IP address type")),
    }
    Ok(config)
}

pub(super) fn distributions(
    db: &Connection,
    ctx: &Context,
    id: &str,
    marker: &str,
    limit: usize,
) -> Result<Vec<Value>, Error> {
    let mut statement = db.prepare(
        "SELECT id FROM cloudfront_distributions WHERE partition=?1 AND account=?2 AND id>=?4
         AND EXISTS (SELECT 1 FROM json_each(document,'$.DistributionConfig.Origins.Items')
                     WHERE json_extract(value,'$.VpcOriginConfig.VpcOriginId')=?3)
         ORDER BY id LIMIT ?5",
    )?;
    Ok(statement
        .query_map(
            params![ctx.partition(), ctx.account, id, marker, limit as i64],
            |row| row.get::<_, String>(0).map(Value::String),
        )?
        .collect::<Result<Vec<_>, _>>()?)
}

fn in_use(db: &Connection, ctx: &Context, id: &str) -> Result<bool, Error> {
    Ok(!distributions(db, ctx, id, "", 1)?.is_empty())
}

fn duplicate(db: &Connection, ctx: &Context, config: &Value, id: &str) -> Result<(), Error> {
    let exists: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM cloudfront_vpc_origins WHERE partition=?1 AND account=?2 AND id<>?3
         AND (name=?4 OR json_extract(document,'$.VpcOriginEndpointConfig.Arn')=?5))",
        params![ctx.partition(), ctx.account, id, text(config,"Name"), text(config,"Arn")], |r| r.get(0),
    )?;
    if exists {
        return Err(error(
            "EntityAlreadyExists",
            "A VPC origin with this name or endpoint already exists",
            StatusCode::CONFLICT,
        ));
    }
    Ok(())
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
    match (method.as_str(), path) {
        ("POST", ["vpc-origin"]) => {
            let config = config(ctx, &input["VpcOriginEndpointConfig"])?;
            let tags = control::tags(&input["Tags"])?;
            duplicate(db, ctx, &config, "")?;
            let id = identifier("vo_");
            let arn = format!(
                "arn:{}:cloudfront::{}:vpcorigin/{id}",
                ctx.partition(),
                ctx.account
            );
            let timestamp = now();
            let doc = json!({"Id":id,"Arn":arn,"AccountId":ctx.account,"Status":"Deployed",
                "CreatedTime":timestamp,"LastModifiedTime":timestamp,"VpcOriginEndpointConfig":config});
            let version = etag();
            db.execute("INSERT INTO cloudfront_vpc_origins(partition,account,id,name,document,etag,tags) VALUES(?1,?2,?3,?4,?5,?6,?7)",
                params![ctx.partition(),ctx.account,id,text(&config,"Name"),doc.to_string(),version,tags.to_string()])?;
            let mut out = Output::new("VpcOrigin", doc)
                .version(version)
                .created(format!("/2020-05-31/vpc-origin/{id}"));
            out.status = StatusCode::ACCEPTED;
            Ok(out)
        }
        ("GET", ["vpc-origin"]) => {
            let limit = control::page_size(query)? + 2;
            let mut statement = db.prepare("SELECT document FROM cloudfront_vpc_origins WHERE partition=?1 AND account=?2 AND id>=?3 ORDER BY id LIMIT ?4")?;
            let mut rows = statement.query(params![
                ctx.partition(),
                ctx.account,
                text(query, "Marker"),
                limit as i64
            ])?;
            let mut summaries = Vec::new();
            while let Some(row) = rows.next()? {
                let doc: Value = serde_json::from_str(&row.get::<_, String>(0)?)?;
                let mut summary = json!({"Name":doc["VpcOriginEndpointConfig"]["Name"],
                    "OriginEndpointArn":doc["VpcOriginEndpointConfig"]["Arn"],
                    "IpAddressType":doc["VpcOriginEndpointConfig"]["IpAddressType"]});
                for field in [
                    "Id",
                    "Arn",
                    "AccountId",
                    "Status",
                    "CreatedTime",
                    "LastModifiedTime",
                ] {
                    summary[field] = doc[field].clone();
                }
                summaries.push(summary);
            }
            Ok(Output::new(
                "VpcOriginList",
                control::page(summaries, query)?,
            ))
        }
        ("GET" | "PUT" | "DELETE", ["vpc-origin", id]) => {
            let (mut doc, version) = load(db, ctx, id)?;
            if method == Method::GET {
                return Ok(Output::new("VpcOrigin", doc).version(version));
            }
            let supplied = headers
                .get("if-match")
                .and_then(|h| h.to_str().ok())
                .filter(|v| !v.is_empty())
                .ok_or_else(|| Error::new("InvalidIfMatchVersion", "If-Match is required"))?;
            if supplied != version {
                return Err(error(
                    "PreconditionFailed",
                    "If-Match does not match the current version",
                    StatusCode::PRECONDITION_FAILED,
                ));
            }
            if method == Method::DELETE {
                if in_use(db, ctx, id)? {
                    return Err(error(
                        "CannotDeleteEntityWhileInUse",
                        "A distribution uses this VPC origin",
                        StatusCode::CONFLICT,
                    ));
                }
                db.execute("DELETE FROM cloudfront_vpc_origins WHERE partition=?1 AND account=?2 AND id=?3", params![ctx.partition(),ctx.account,id])?;
                doc["Status"] = json!("Deleted");
            } else {
                let config = config(ctx, input)?;
                if config["Arn"] != doc["VpcOriginEndpointConfig"]["Arn"] && in_use(db, ctx, id)? {
                    return Err(error(
                        "CannotUpdateEntityWhileInUse",
                        "A distribution uses this VPC origin endpoint",
                        StatusCode::CONFLICT,
                    ));
                }
                duplicate(db, ctx, &config, id)?;
                doc["VpcOriginEndpointConfig"] = config;
            }
            doc["LastModifiedTime"] = json!(now());
            let version = etag();
            if method == Method::PUT {
                db.execute("UPDATE cloudfront_vpc_origins SET name=?1,document=?2,etag=?3 WHERE partition=?4 AND account=?5 AND id=?6",
                    params![text(&doc["VpcOriginEndpointConfig"],"Name"),doc.to_string(),version,ctx.partition(),ctx.account,id])?;
            }
            let mut out = Output::new("VpcOrigin", doc).version(version);
            out.status = StatusCode::ACCEPTED;
            Ok(out)
        }
        _ => Err(invalid("Invalid VPC origin operation")),
    }
}
