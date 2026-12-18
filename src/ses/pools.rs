//! Dedicated IP pools and preprovisioned local address assignments.
use super::*;

const DEFAULT_POOL: &str = "ses-default-dedicated-pool";

pub(super) fn pool(db: &Connection, ctx: &Context, n: &str) -> Result<Value, Error> {
    name(n)?;
    if n == DEFAULT_POOL {
        return Ok(json!({"PoolName":n,"ScalingMode":"STANDARD"}));
    }
    load(db, ctx, "dedicated-ip-pool", n)
}

fn scaling_mode(input: &Value) -> Result<&str, Error> {
    let mode = required(input, "ScalingMode")?;
    if !["STANDARD", "MANAGED"].contains(&mode) {
        return Err(invalid("ScalingMode must be STANDARD or MANAGED"));
    }
    Ok(mode)
}

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    match action {
        "ListDedicatedIpPools" => {
            let mut rows: Vec<Value> = tenants::resources(db, ctx, "dedicated-ip-pool")?
                .into_iter()
                .map(|v| v["PoolName"].clone())
                .collect();
            if tenants::resources(db, ctx, "dedicated-ip")?
                .iter()
                .any(|v| v["PoolName"] == DEFAULT_POOL)
                && !rows.iter().any(|v| v == DEFAULT_POOL)
            {
                rows.push(json!(DEFAULT_POOL));
                rows.sort_by(|a, b| a.as_str().cmp(&b.as_str()));
            }
            tenants::page(ctx, action, input, "DedicatedIpPools", rows)
        }
        "GetDedicatedIps" => {
            let mut rows = tenants::resources(db, ctx, "dedicated-ip")?;
            if input.get("PoolName").is_some() {
                let n = required(input, "PoolName")?;
                pool(db, ctx, n)?;
                rows.retain(|v| v["PoolName"] == n);
            }
            tenants::page(ctx, action, input, "DedicatedIps", rows)
        }
        "GetDedicatedIp" | "PutDedicatedIpInPool" | "PutDedicatedIpWarmupAttributes" => {
            let ip = required(input, "Ip")?;
            ip.parse::<std::net::Ipv4Addr>()
                .map_err(|_| invalid("Ip must be an IPv4 address"))?;
            let mut address = load(db, ctx, "dedicated-ip", ip)?;
            if action == "GetDedicatedIp" {
                return Ok(json!({"DedicatedIp":address}));
            }
            let source = address["PoolName"].as_str().unwrap_or(DEFAULT_POOL);
            if pool(db, ctx, source)?["ScalingMode"] == "MANAGED" {
                return Err(invalid("Managed dedicated IPs cannot be updated manually"));
            }
            if action == "PutDedicatedIpInPool" {
                let destination = required(input, "DestinationPoolName")?;
                if pool(db, ctx, destination)?["ScalingMode"] == "MANAGED" {
                    return Err(invalid("IPs cannot be moved into a managed pool manually"));
                }
                address["PoolName"] = json!(destination);
            } else {
                let percentage = input["WarmupPercentage"]
                    .as_u64()
                    .filter(|n| *n <= 100)
                    .ok_or_else(|| invalid("WarmupPercentage must be an integer from 0 to 100"))?;
                address["WarmupPercentage"] = json!(percentage);
                address["WarmupStatus"] = json!(if percentage == 100 {
                    "DONE"
                } else {
                    "IN_PROGRESS"
                });
            }
            save(db, ctx, "dedicated-ip", ip, &address)?;
            Ok(json!({}))
        }
        "CreateDedicatedIpPool"
        | "GetDedicatedIpPool"
        | "DeleteDedicatedIpPool"
        | "PutDedicatedIpPoolScalingAttributes" => {
            let n = required(input, "PoolName")?;
            name(n)?;
            if action == "GetDedicatedIpPool" {
                let p = pool(db, ctx, n)?;
                return Ok(
                    json!({"DedicatedIpPool":{"PoolName":n,"ScalingMode":p["ScalingMode"]}}),
                );
            }
            if n.starts_with("ses-") {
                return Err(invalid("Pool names beginning with ses- are reserved"));
            }
            if action == "CreateDedicatedIpPool" {
                let mode = if input.get("ScalingMode").is_some() {
                    scaling_mode(input)?
                } else {
                    "STANDARD"
                };
                create(
                    db,
                    ctx,
                    "dedicated-ip-pool",
                    n,
                    &json!({"PoolName":n,"ScalingMode":mode,"Tags":tags(input.get("Tags"))?}),
                )?;
                return Ok(json!({}));
            }
            let mut p = pool(db, ctx, n)?;
            if action == "PutDedicatedIpPoolScalingAttributes" {
                let mode = scaling_mode(input)?;
                if p["ScalingMode"] == "MANAGED" && mode == "STANDARD" {
                    return Err(invalid(
                        "Managed pools cannot be converted to standard pools",
                    ));
                }
                p["ScalingMode"] = json!(mode);
                if mode == "MANAGED" {
                    for mut address in tenants::resources(db, ctx, "dedicated-ip")? {
                        if address["PoolName"] == n {
                            address["WarmupStatus"] = json!("NOT_APPLICABLE");
                            address["WarmupPercentage"] = json!(-1);
                            save(db, ctx, "dedicated-ip", required(&address, "Ip")?, &address)?;
                        }
                    }
                }
                save(db, ctx, "dedicated-ip-pool", n, &p)?;
            } else {
                if tenants::resources(db, ctx, "configuration-set")?
                    .iter()
                    .any(|set| set["DeliveryOptions"]["SendingPoolName"] == n)
                {
                    return Err(invalid("Pool is referenced by a configuration set"));
                }
                for mut address in tenants::resources(db, ctx, "dedicated-ip")? {
                    if address["PoolName"] == n {
                        if p["ScalingMode"] == "MANAGED" {
                            delete(db, ctx, "dedicated-ip", required(&address, "Ip")?)?;
                        } else {
                            address["PoolName"] = json!(DEFAULT_POOL);
                            save(db, ctx, "dedicated-ip", required(&address, "Ip")?, &address)?;
                        }
                    }
                }
                delete(db, ctx, "dedicated-ip-pool", n)?;
            }
            Ok(json!({}))
        }
        _ => Err(Error::unsupported(action)),
    }
}

// The local sender never binds a socket. Model one address per active managed
// pool using TEST-NET-1, while standard pools use preprovisioned addresses.
pub(super) fn select(db: &Connection, ctx: &Context, name: &str) -> Result<Option<String>, Error> {
    if name == "ses-shared-pool" {
        return Ok(None);
    }
    let address: Option<String> = db
        .query_row(
            "SELECT name FROM ses_resources WHERE account=?1 AND region=?2 AND kind='dedicated-ip'
         AND json_extract(document,'$.PoolName')=?3 ORDER BY random() LIMIT 1",
            params![ctx.account, ctx.region, name],
            |row| row.get(0),
        )
        .optional()?;
    if address.is_some() || pool(db, ctx, name)?["ScalingMode"] != "MANAGED" {
        return Ok(address);
    }
    let mut statement = db.prepare(
        "SELECT name FROM ses_resources WHERE account=?1 AND region=?2 AND kind='dedicated-ip'",
    )?;
    let used = statement
        .query_map(params![ctx.account, ctx.region], |row| {
            row.get::<_, String>(0)
        })?
        .collect::<Result<std::collections::HashSet<_>, _>>()?;
    let ip = (1..=254)
        .map(|n| format!("192.0.2.{n}"))
        .find(|ip| !used.contains(ip))
        .ok_or_else(|| {
            Error::new(
                "LimitExceededException",
                "Local managed address space exhausted",
            )
        })?;
    save(
        db,
        ctx,
        "dedicated-ip",
        &ip,
        &json!({"Ip":ip,"WarmupStatus":"NOT_APPLICABLE","WarmupPercentage":-1,"PoolName":name}),
    )?;
    Ok(Some(ip))
}
