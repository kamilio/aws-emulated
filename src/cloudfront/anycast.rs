use super::*;

fn load(db: &Connection, ctx: &Context, id: &str) -> Result<(Value, String, u32), Error> {
    let (raw, version, slot) = db.query_row(
        "SELECT document,etag,slot FROM cloudfront_anycast WHERE partition=?1 AND account=?2 AND id=?3",
        params![ctx.partition(),ctx.account,id],
        |r| Ok((r.get::<_,String>(0)?,r.get(1)?,r.get(2)?))
    ).optional()?.ok_or_else(||error("EntityNotFound","Unknown Anycast IP list",StatusCode::NOT_FOUND))?;
    Ok((serde_json::from_str(&raw)?, version, slot))
}

pub(super) fn check(db: &Connection, ctx: &Context, id: &str) -> Result<(), Error> {
    load(db, ctx, id).map(|_| ())
}

// Reserve a /27 per list in the benchmarking range and a matching documentation
// IPv6 prefix. The stable slot keeps addresses unchanged when adding a family.
fn output(mut doc: Value, version: String, slot: u32) -> Output {
    let count = doc["IpCount"].as_u64().unwrap() as u32;
    let mut ips = Vec::new();
    if doc["IpAddressType"] != "ipv6" {
        for i in 1..=count {
            ips.push(std::net::Ipv4Addr::from(0xc6120000 + slot * 32 + i).to_string());
        }
    }
    if doc["IpAddressType"] != "ipv4" {
        for i in 1..=count {
            ips.push(format!("2001:db8:{slot:x}::{i:x}"));
        }
    }
    doc["AnycastIps"] = json!(ips);
    Output::new("AnycastIpList", doc).version(version)
}

fn address_type(input: &Value) -> Result<&str, Error> {
    if input
        .get("IpamCidrConfigs")
        .is_some_and(|v| v.as_array().is_none_or(|a| !a.is_empty()))
    {
        return Err(Error::new(
            "UnsupportedOperation",
            "IPAM pool allocation is unavailable",
        ));
    }
    match input.get("IpAddressType") {
        None => Ok("ipv4"),
        Some(v) => v
            .as_str()
            .filter(|t| matches!(*t, "ipv4" | "ipv6" | "dualstack"))
            .ok_or_else(|| invalid("Invalid IP address type")),
    }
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
        ("POST", [_]) => {
            let name = required(input, "Name")?;
            if name.len() > 64
                || !name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-_".contains(&b))
            {
                return Err(invalid("Invalid Anycast IP list name"));
            }
            let count = number(&input["IpCount"])
                .filter(|n| matches!(n, 3 | 21))
                .ok_or_else(|| invalid("IpCount must be 3 or 21"))?;
            let family = address_type(input)?;
            let tags = control::tags(&input["Tags"])?;
            let id = identifier("A");
            let arn = format!(
                "arn:{}:cloudfront::{}:anycast-ip-list/{id}",
                ctx.partition(),
                ctx.account
            );
            let doc = json!({"Id":id,"Name":name,"Status":"Deployed","Arn":arn,"IpCount":count,"IpAddressType":family,"LastModifiedTime":now()});
            let version = etag();
            let slot:u32=db.query_row("SELECT min(candidate) FROM (SELECT 0 AS candidate UNION ALL SELECT slot+1 FROM cloudfront_anycast) WHERE candidate NOT IN (SELECT slot FROM cloudfront_anycast)",[],|r|r.get(0))?;
            if slot >= 4096 {
                return Err(Error::new(
                    "EntityLimitExceeded",
                    "No local Anycast slots available",
                ));
            }
            if db.execute("INSERT INTO cloudfront_anycast(slot,partition,account,id,name,document,etag,tags) VALUES(?1,?2,?3,?4,?5,?6,?7,?8) ON CONFLICT(partition,account,name) DO NOTHING",params![slot,ctx.partition(),ctx.account,id,name,doc.to_string(),version,tags.to_string()])?==0{
                return Err(error("EntityAlreadyExists","Anycast IP list name already exists",StatusCode::CONFLICT));
            }
            let mut out = output(doc, version, slot);
            out.status = StatusCode::ACCEPTED;
            Ok(out)
        }
        ("GET", [_]) => {
            let mut stmt=db.prepare("SELECT document,etag FROM cloudfront_anycast WHERE partition=?1 AND account=?2 ORDER BY id")?;
            let mut rows = stmt.query(params![ctx.partition(), ctx.account])?;
            let mut summaries = Vec::new();
            while let Some(row) = rows.next()? {
                let mut doc: Value = serde_json::from_str(&row.get::<_, String>(0)?)?;
                doc["ETag"] = json!(row.get::<_, String>(1)?);
                summaries.push(doc);
            }
            Ok(Output::new(
                "AnycastIpListCollection",
                control::page(summaries, query)?,
            ))
        }
        ("GET" | "PUT" | "DELETE", [_, id]) => {
            let (mut doc, version, slot) = load(db, ctx, id)?;
            if method == Method::GET {
                return Ok(output(doc, version, slot));
            }
            control::check_match(headers, &version)?;
            if method == Method::DELETE {
                let in_use: bool = db.query_row(
                    "SELECT EXISTS(SELECT 1 FROM cloudfront_distributions WHERE partition=?1 AND account=?2
                        AND json_extract(document,'$.DistributionConfig.AnycastIpListId')=?3)
                     OR EXISTS(SELECT 1 FROM cloudfront_connection_groups WHERE partition=?1 AND account=?2
                        AND json_extract(document,'$.AnycastIpListId')=?3)",
                    params![ctx.partition(),ctx.account,id], |r| r.get(0))?;
                if in_use {
                    return Err(error("CannotDeleteEntityWhileInUse","A distribution or connection group uses this list",StatusCode::CONFLICT));
                }
                db.execute("DELETE FROM cloudfront_anycast WHERE slot=?1", [slot])?;
                return Ok(Output::empty(StatusCode::NO_CONTENT));
            }
            let family = address_type(input)?;
            if input.get("IpAddressType").is_none() {
                return Err(invalid("Specify an IP address type"));
            }
            doc["IpAddressType"] = json!(family);
            doc["LastModifiedTime"] = json!(now());
            let version = etag();
            db.execute(
                "UPDATE cloudfront_anycast SET document=?1,etag=?2 WHERE slot=?3",
                params![doc.to_string(), version, slot],
            )?;
            Ok(output(doc, version, slot))
        }
        _ => Err(invalid("Invalid Anycast IP list operation")),
    }
}
