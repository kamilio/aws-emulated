use super::*;

pub(super) fn load(db: &Connection, ctx: &Context, id: &str) -> Result<Value, Error> {
    let raw: String = db
        .query_row(
            "SELECT document FROM rest_gateway_vpc_links WHERE account=?1 AND region=?2 AND id=?3",
            params![ctx.account, ctx.region, id],
            |r| r.get(0),
        )
        .optional()?
        .ok_or_else(missing)?;
    Ok(serde_json::from_str(&raw)?)
}

pub(super) fn save(db: &Connection, ctx: &Context, value: &Value) -> Result<(), Error> {
    db.execute(
        "INSERT INTO rest_gateway_vpc_links(account,region,id,document) VALUES(?1,?2,?3,?4) ON CONFLICT(account,region,id) DO UPDATE SET document=excluded.document",
        params![ctx.account, ctx.region, required(value, "id")?, value.to_string()],
    )?;
    Ok(())
}

fn target(db: &Connection, ctx: &Context, value: &Value) -> Result<(), Error> {
    let targets = value["targetArns"]
        .as_array()
        .filter(|v| v.len() == 1)
        .ok_or_else(|| invalid("targetArns must contain exactly one network load balancer ARN"))?;
    let arn = targets[0]
        .as_str()
        .ok_or_else(|| invalid("Invalid network load balancer ARN"))?;
    let prefix = format!(
        "arn:{}:elasticloadbalancing:{}:{}:loadbalancer/net/",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    if !arn.strip_prefix(&prefix).is_some_and(|v| {
        let parts = v.split('/').collect::<Vec<_>>();
        parts.len() == 2 && parts.iter().all(|v| !v.is_empty())
    }) {
        return Err(invalid(
            "Target must be a network load balancer in this account and region",
        ));
    }
    #[cfg(feature = "elbv2")]
    {
        let (balancer, _) = crate::elbv2_catalog::load(db, ctx, "loadbalancer", arn)
            .map_err(|e| invalid(e.message))?;
        if balancer["Type"] != "network" {
            return Err(invalid("Target must be a network load balancer"));
        }
        Ok(())
    }
    #[cfg(not(feature = "elbv2"))]
    {
        let _ = db;
        Err(Error::unsupported(
            "REST VPC links require the ELBv2 module",
        ))
    }
}

pub(super) fn control(
    db: &Connection,
    ctx: &Context,
    method: &Method,
    uri: &Uri,
    p: &[&str],
    input: &Value,
) -> Result<(StatusCode, Value), Error> {
    if p.len() == 1 {
        return match *method {
            Method::GET => {
                let mut stmt = db.prepare("SELECT document FROM rest_gateway_vpc_links WHERE account=?1 AND region=?2 ORDER BY id")?;
                let rows = stmt
                    .query_map(params![ctx.account, ctx.region], |r| r.get::<_, String>(0))?
                    .collect::<Result<Vec<_>, _>>()?;
                let values = rows
                    .into_iter()
                    .map(|raw| serde_json::from_str(&raw))
                    .collect::<Result<Vec<Value>, _>>()?;
                Ok((StatusCode::OK, page(ctx, uri, values)?))
            }
            Method::POST => {
                required(input, "name")?;
                if input.get("description").is_some_and(|v| !v.is_string()) {
                    return Err(invalid("description must be a string"));
                }
                let tags = input.get("tags").cloned().unwrap_or_else(|| json!({}));
                validation::tags(&tags)?;
                target(db, ctx, input)?;
                let mut value = json!({"id":id(),"name":input["name"],"targetArns":input["targetArns"],"status":"AVAILABLE","tags":tags});
                if let Some(description) = input.get("description") {
                    value["description"] = description.clone();
                }
                save(db, ctx, &value)?;
                Ok((StatusCode::ACCEPTED, value))
            }
            _ => Err(Error::unsupported("VPC link operation")),
        };
    }
    if p.len() != 2 {
        return Err(missing());
    }
    let id = p[1];
    let mut value = load(db, ctx, id)?;
    match *method {
        Method::GET => Ok((StatusCode::OK, value)),
        Method::PATCH => {
            for operation in input["patchOperations"]
                .as_array()
                .ok_or_else(|| invalid("patchOperations is required"))?
            {
                if operation["op"] != "replace"
                    || !matches!(operation["path"].as_str(), Some("/name" | "/description"))
                {
                    return Err(invalid(
                        "VPC links support replacing /name and /description only",
                    ));
                }
            }
            validation::patch(&mut value, input, &["name", "description"])?;
            required(&value, "name")?;
            save(db, ctx, &value)?;
            Ok((StatusCode::OK, value))
        }
        Method::DELETE => {
            if crate::gateway::rest_link_in_use(db, ctx, id)? {
                return Err(conflict("VPC link is referenced by an integration"));
            }
            db.execute(
                "DELETE FROM rest_gateway_vpc_links WHERE account=?1 AND region=?2 AND id=?3",
                params![ctx.account, ctx.region, id],
            )?;
            Ok((StatusCode::ACCEPTED, json!({})))
        }
        _ => Err(Error::unsupported("VPC link operation")),
    }
}
