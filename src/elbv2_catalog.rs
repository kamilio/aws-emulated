//! Persistent load-balancer targets shared by service schedulers and the ELB API.
pub mod deployments;
#[cfg(feature = "elbv2")]
pub mod metrics;

#[cfg(feature = "elbv2")]
pub use crate::certificates::certified_key;

use crate::{Context, Error};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

pub const HOSTED_ZONE: &str = "Z35SXDOTRQ7X7K";

pub fn load_balancer_name(document: &Value) -> Option<String> {
    let arn = document["LoadBalancerArn"].as_str()?;
    let region = arn.split(':').nth(3)?;
    let id = arn.rsplit('/').next()?;
    let name = document["LoadBalancerName"].as_str()?;
    let internal = if document["Scheme"] == "internal" {
        "internal-"
    } else {
        ""
    };
    let suffix = if arn.starts_with("arn:aws-cn:") {
        "amazonaws.com.cn"
    } else {
        "amazonaws.com"
    };
    Some(if document["Type"] == "network" {
        format!("{internal}{name}-{id}.elb.{region}.{suffix}")
    } else {
        format!("{internal}{name}-{id}.{region}.elb.{suffix}")
    })
}

/// Load balancers are healthy when active and every associated group has a healthy target.
pub(crate) fn alias_catalog(db: &Connection, account: &str) -> Result<Vec<Value>, Error> {
    let mut targets = BTreeMap::new();
    let mut listeners = BTreeMap::new();
    let mut groups = BTreeMap::new();
    let mut associations = Vec::new();
    let mut stmt = db.prepare_cached(
        "SELECT kind,arn,document,internal FROM elbv2_resources WHERE account=?1 AND kind IN ('loadbalancer','listener','rule','targetgroup')",
    )?;
    for row in stmt.query_map([account], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, String>(1)?,
            r.get::<_, String>(2)?,
            r.get::<_, String>(3)?,
        ))
    })? {
        let (kind, arn, document, internal) = row?;
        match kind.as_str() {
            "loadbalancer" => {
                let lb: Value = serde_json::from_str(&document)?;
                targets.insert(arn, json!({
                    "DNSName":lb["DNSName"],
                    "AdvertisedName":load_balancer_name(&lb),
                    "IpAddressType":lb["IpAddressType"],
                    "CanonicalHostedZoneId":lb["CanonicalHostedZoneId"],
                    "Healthy":matches!(text(&lb["State"], "Code"), "active" | "active_impaired"),
                }));
            }
            "targetgroup" => {
                let internal: Value = serde_json::from_str(&internal)?;
                groups.insert(
                    arn,
                    internal["targets"].as_array().is_some_and(|targets| {
                        targets.iter().any(|target| {
                            target.get("removeAt").is_none()
                                && target["health"]["State"] == "healthy"
                        })
                    }),
                );
            }
            "listener" | "rule" => {
                let document: Value = serde_json::from_str(&document)?;
                let (listener, actions) = if kind == "listener" {
                    listeners.insert(arn.clone(), required(&document, "LoadBalancerArn")?.to_owned());
                    (arn, &document["DefaultActions"])
                } else {
                    let internal: Value = serde_json::from_str(&internal)?;
                    (required(&internal, "listener")?.to_owned(), &document["Actions"])
                };
                for action in actions.as_array().into_iter().flatten() {
                    for (group, _) in forward_groups(action) {
                        associations.push((listener.clone(), group.to_owned()));
                    }
                }
            }
            _ => unreachable!(),
        }
    }
    for (listener, group) in associations {
        if groups.get(&group) != Some(&true)
            && let Some(balancer) = listeners.get(&listener)
            && let Some(target) = targets.get_mut(balancer)
        {
            target["Healthy"] = json!(false);
        }
    }
    Ok(targets.into_values().collect())
}

#[cfg(feature = "elbv2")]
pub fn alias_targets(store: &crate::Store, ctx: &Context) -> Result<Value, Error> {
    let db = store.lock()?;
    Ok(json!({"Targets": alias_catalog(&db, &ctx.account)?}))
}

fn invalid(message: impl Into<String>) -> Error {
    Error::new("ValidationError", message)
}
fn text<'a>(value: &'a Value, key: &str) -> &'a str {
    value[key].as_str().unwrap_or_default()
}
fn required<'a>(value: &'a Value, key: &str) -> Result<&'a str, Error> {
    value[key]
        .as_str()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| invalid(format!("{key} is required")))
}
fn integer(value: &Value, key: &str, default: i64, min: i64, max: i64) -> Result<i64, Error> {
    let n = value[key]
        .as_str()
        .map(str::parse::<i64>)
        .transpose()
        .map_err(|_| invalid(format!("Invalid {key}")))?
        .unwrap_or(default);
    if !(min..=max).contains(&n) {
        return Err(invalid(format!("Invalid {key}")));
    }
    Ok(n)
}
fn list(value: &Value, key: &str) -> Vec<Value> {
    value[key].as_array().cloned().unwrap_or_default()
}
pub fn key(kind: &str) -> &'static str {
    match kind {
        "loadbalancer" => "LoadBalancerArn",
        "targetgroup" => "TargetGroupArn",
        "listener" => "ListenerArn",
        _ => "RuleArn",
    }
}
pub fn missing(kind: &str) -> Error {
    Error::new(
        match kind {
            "loadbalancer" => "LoadBalancerNotFound",
            "targetgroup" => "TargetGroupNotFound",
            "listener" => "ListenerNotFound",
            _ => "RuleNotFound",
        },
        format!("{kind} does not exist"),
    )
}
pub fn load(
    db: &Connection,
    ctx: &Context,
    kind: &str,
    arn: &str,
) -> Result<(Value, Value), Error> {
    let row:Option<(String,String)>=db.query_row("SELECT document,internal FROM elbv2_resources WHERE account=?1 AND region=?2 AND kind=?3 AND arn=?4",params![ctx.account,ctx.region,kind,arn],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    let (doc, internal) = row.ok_or_else(|| missing(kind))?;
    Ok((
        serde_json::from_str(&doc)?,
        serde_json::from_str(&internal)?,
    ))
}
pub fn resources(db: &Connection, ctx: &Context, kind: &str) -> Result<Vec<(Value, Value)>, Error> {
    let mut stmt=db.prepare("SELECT document,internal FROM elbv2_resources WHERE account=?1 AND region=?2 AND kind=?3 ORDER BY arn")?;
    let rows = stmt
        .query_map(params![ctx.account, ctx.region, kind], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    rows.into_iter()
        .map(|(a, b)| Ok((serde_json::from_str(&a)?, serde_json::from_str(&b)?)))
        .collect()
}
pub fn save(
    db: &Connection,
    ctx: &Context,
    kind: &str,
    doc: &Value,
    internal: &Value,
) -> Result<(), Error> {
    db.execute("INSERT INTO elbv2_resources(account,region,kind,arn,document,internal) VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(account,region,kind,arn) DO UPDATE SET document=excluded.document,internal=excluded.internal",params![ctx.account,ctx.region,kind,required(doc,key(kind))?,doc.to_string(),internal.to_string()])?;
    Ok(())
}
/// Groups eligible for an action, including zero-weight groups still in use.
pub fn forward_groups(action: &Value) -> Vec<(&str, u64)> {
    if action["Type"] != "forward" {
        return vec![];
    }
    if let Some(groups) = action["ForwardConfig"]["TargetGroups"].as_array() {
        groups
            .iter()
            .filter_map(|group| {
                Some((
                    group["TargetGroupArn"].as_str()?,
                    group["Weight"].as_u64().unwrap_or(1),
                ))
            })
            .collect()
    } else {
        action["TargetGroupArn"]
            .as_str()
            .map(|arn| vec![(arn, 1)])
            .unwrap_or_default()
    }
}
pub fn group_associations(
    db: &Connection,
    ctx: &Context,
) -> Result<BTreeMap<String, BTreeSet<String>>, Error> {
    let mut groups = BTreeMap::<String, BTreeSet<String>>::new();
    let mut listeners = BTreeMap::new();
    let mut record = |lb: &str, actions: &Value| {
        for action in actions.as_array().into_iter().flatten() {
            for (group, _) in forward_groups(action) {
                groups.entry(group.to_owned()).or_default().insert(lb.to_owned());
            }
        }
    };
    for (listener, _) in resources(db, ctx, "listener")? {
        let lb = required(&listener, "LoadBalancerArn")?;
        record(lb, &listener["DefaultActions"]);
        listeners.insert(required(&listener, "ListenerArn")?.to_owned(), lb.to_owned());
    }
    for (rule, private) in resources(db, ctx, "rule")? {
        if let Some(lb) = listeners.get(text(&private, "listener")) {
            record(lb, &rule["Actions"]);
        }
    }
    Ok(groups)
}

pub fn associations(db: &Connection, ctx: &Context, target: &str) -> Result<Vec<String>, Error> {
    Ok(group_associations(db, ctx)?.remove(target).unwrap_or_default().into_iter().collect())
}

fn target(input: &Value, group: &Value) -> Result<Value, Error> {
    let id = required(input, "Id")?;
    if group["TargetType"] == "lambda" {
        if input.get("Port").is_some() || input.get("AvailabilityZone").is_some() {
            return Err(invalid(
                "Lambda targets do not have ports or Availability Zones",
            ));
        }
        return Ok(json!({"Id":id}));
    }
    let mut value = json!({"Id":id,"Port":integer(input,"Port",group["Port"].as_i64().expect("port"),1,65535)?});
    if group["TargetType"] == "ip" && group["IpAddressType"] == "ipv6" {
        let address = id.parse::<std::net::Ipv6Addr>()
            .map_err(|_| Error::new("InvalidTarget", "Target ID must be an IPv6 address"))?;
        if address.to_ipv4_mapped().is_some() || address.is_unspecified() || address.is_multicast() {
            return Err(Error::new("InvalidTarget", "Expected a unicast IPv6 target"));
        }
        value["Id"] = json!(address.to_string());
    }
    if let Some(zone) = input.get("AvailabilityZone") {
        value["AvailabilityZone"] = zone.clone();
    }
    Ok(value)
}
pub fn targets(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    targets_checked(db, ctx, action, input, &Value::Null)
}

/// Apply target changes with current validation from the target group's EC2 owner.
pub fn targets_checked(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
    checked: &Value,
) -> Result<Value, Error> {
    let (group, mut private) = load(db, ctx, "targetgroup", required(input, "TargetGroupArn")?)?;
    let selected = list(input, "Targets")
        .iter()
        .map(|t| target(t, &group))
        .collect::<Result<Vec<_>, _>>()?;
    let now = chrono::Utc::now().timestamp_millis();
    let mut rows = list(&private, "targets");
    let result = if action == "RegisterTargets" {
        if group["TargetType"] == "lambda" {
            let ids = rows
                .iter()
                .filter(|r| r.get("removeAt").is_none())
                .map(|r| text(&r["Target"], "Id"))
                .chain(selected.iter().map(|v| text(v, "Id")))
                .collect::<BTreeSet<_>>();
            if ids.len() > 1 {
                return Err(Error::new(
                    "TooManyTargets",
                    "A Lambda target group supports one function",
                ));
            }
        }
        for value in selected {
            let id = required(&value, "Id")?;
            if group["TargetType"] == "lambda" {
                if !id.starts_with(&format!(
                    "arn:{}:lambda:{}:{}:function:",
                    ctx.partition(),
                    ctx.region,
                    ctx.account
                )) {
                    return Err(Error::new(
                        "InvalidTarget",
                        "Lambda target must be a function ARN in this account and region",
                    ));
                }
                #[cfg(feature = "lambda")]
                crate::lambda::validate_event_target(db, ctx, id)
                    .map_err(|e| Error::new("InvalidTarget", e.message))?;
                #[cfg(not(feature = "lambda"))]
                return Err(Error::unsupported(
                    "Lambda targets require the Lambda module",
                ));
            } else if group["TargetType"] == "instance" {
                let instance = if let Some(token) = private["network"].as_str() {
                    if checked["owner"] != group["TargetGroupArn"] || checked["token"] != token {
                        return Err(Error::new(
                            "InvalidTarget",
                            "Target group requires current EC2 validation",
                        ));
                    }
                    checked["Instances"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .find(|v| v["instanceId"] == id)
                        .cloned()
                        .ok_or_else(|| {
                            Error::new("InvalidTarget", "Instance was not validated by EC2")
                        })?
                } else {
                    #[cfg(not(feature = "ec2"))]
                    return Err(Error::unsupported(
                        "Instance targets require the local EC2 module",
                    ));
                    #[cfg(feature = "ec2")]
                    crate::ec2_catalog::load(db, ctx, "instance", id)
                        .map_err(|e| Error::new("InvalidTarget", e.message))?
                };
                if instance["vpcId"] != group["VpcId"]
                    || matches!(
                        text(&instance["instanceState"], "name"),
                        "terminated" | "shutting-down"
                    )
                {
                    return Err(Error::new(
                        "InvalidTarget",
                        "Instance is unavailable or belongs to another VPC",
                    ));
                }
                if group["IpAddressType"] == "ipv6" && !instance["ipv6Address"].is_string() {
                    return Err(Error::new("InvalidTarget", "Instance requires a primary IPv6 address"));
                }
            } else if group["IpAddressType"] != "ipv6" && id.parse::<std::net::Ipv4Addr>().is_err() {
                return Err(Error::new(
                    "InvalidTarget",
                    "Target ID must be an IPv4 address",
                ));
            }
            if rows.iter().any(|t| {
                t["Target"]["Id"] == value["Id"]
                    && t["Target"]["Port"] == value["Port"]
                    && t.get("removeAt").is_none()
            }) {
                continue;
            }
            rows.retain(|t| {
                t["Target"]["Id"] != value["Id"] || t["Target"]["Port"] != value["Port"]
            });
            rows.push(json!({"Target":value,"generation":uuid::Uuid::new_v4().to_string(),"nextCheck":0,"successes":0,"failures":0,"health":{"State":"initial","Reason":"Elb.RegistrationInProgress","Description":"Target registration is in progress"}}));
        }
        private["targets"] = json!(rows);
        save(db, ctx, "targetgroup", &group, &private)?;
        json!({})
    } else if action == "DeregisterTargets" {
        let delay = text(
            &private["attributes"],
            "deregistration_delay.timeout_seconds",
        )
        .parse::<i64>()
        .unwrap_or(if group["TargetType"] == "lambda" {
            0
        } else {
            300
        }) * 1000;
        for row in &mut rows {
            if selected
                .iter()
                .any(|v| v["Id"] == row["Target"]["Id"] && v["Port"] == row["Target"]["Port"])
                && row.get("removeAt").is_none()
            {
                row["removeAt"] = json!(now + delay);
                row["health"] = json!({"State":"draining","Reason":"Target.DeregistrationInProgress","Description":"Target deregistration is in progress"});
            }
        }
        rows.retain(|r| r["removeAt"].as_i64().is_none_or(|time| time > now));
        private["targets"] = json!(rows);
        save(db, ctx, "targetgroup", &group, &private)?;
        json!({})
    } else {
        let attached = !associations(db, ctx, required(&group, "TargetGroupArn")?)?.is_empty();
        let selected = if selected.is_empty() {
            rows.iter()
                .filter(|r| r["removeAt"].as_i64().is_none_or(|time| time > now))
                .map(|r| r["Target"].clone())
                .collect()
        } else {
            selected
        };
        let result=selected.into_iter().map(|target|{
            let row=rows.iter().find(|r|r["Target"]["Id"]==target["Id"]&&r["Target"]["Port"]==target["Port"]&&r["removeAt"].as_i64().is_none_or(|time|time>now));
            let health=match row{None=>json!({"State":"unused","Reason":"Target.NotRegistered","Description":"Target is not registered"}),Some(r) if r.get("removeAt").is_some()=>r["health"].clone(),Some(_) if !attached=>json!({"State":"unused","Reason":"Target.NotInUse","Description":"Target group is not attached to a load balancer"}),Some(_) if group["TargetType"]=="lambda" && group["HealthCheckEnabled"]==false=>json!({"State":"unavailable","Reason":"Target.HealthCheckDisabled","Description":"Health checks are disabled"}),Some(r)=>r["health"].clone()};
            let port=if group["HealthCheckPort"]=="traffic-port"{target["Port"].to_string()}else{text(&group,"HealthCheckPort").to_owned()};
            if group["TargetType"]=="lambda" {json!({"Target":target,"TargetHealth":health})} else {json!({"Target":target,"HealthCheckPort":port,"TargetHealth":health})}
        }).collect::<Vec<_>>();
        json!({"TargetHealthDescriptions":result})
    };
    Ok(result)
}

/// Resolve a scoped private gateway listener, exposing only its public trust root.
#[cfg(feature = "elbv2")]
pub fn gateway_listener(
    store: &crate::Store,
    ctx: &Context,
    input: &Value,
) -> Result<Value, Error> {
    let db = store.lock()?;
    let (listener, private, balancer) = if input.get("ListenerArn").is_some() {
        let arn = required(input, "ListenerArn")?;
        let prefix = format!(
            "arn:{}:elasticloadbalancing:{}:{}:listener/",
            ctx.partition(),
            ctx.region,
            ctx.account
        );
        if !arn
            .strip_prefix(&prefix)
            .is_some_and(|v| v.starts_with("app/") || v.starts_with("net/"))
        {
            return Err(invalid(
                "Listener ARN must match the caller account and region",
            ));
        }
        let (listener, private) = load(&db, ctx, "listener", arn)?;
        let (balancer, _) = load(
            &db,
            ctx,
            "loadbalancer",
            required(&listener, "LoadBalancerArn")?,
        )?;
        (listener, private, balancer)
    } else {
        let arn = required(input, "LoadBalancerArn")?;
        let (balancer, _) = load(&db, ctx, "loadbalancer", arn)?;
        let Some(port) = input.get("Port") else {
            return Ok(json!({
                "LoadBalancerArn":balancer["LoadBalancerArn"],
                "Type":balancer["Type"],
                "VpcId":balancer["VpcId"],
            }));
        };
        let port = port.as_i64().filter(|port| (1..=65535).contains(port))
            .ok_or_else(|| invalid("Invalid Port"))?;
        let listener_arn: String = db.prepare_cached("SELECT arn FROM elbv2_resources WHERE account=?1 AND region=?2 AND kind='listener'
            AND json_extract(document,'$.LoadBalancerArn')=?3 AND json_extract(document,'$.Port')=?4")?.query_row(
            params![ctx.account,ctx.region,arn,port], |r|r.get(0)).optional()?.ok_or_else(|| missing("listener"))?;
        let (listener, private) = load(&db, ctx, "listener", &listener_arn)?;
        (listener, private, balancer)
    };
    let local: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='acm_authority')", [], |r| r.get(0))?;
    let root: Option<String> = if private["certificateOwner"] == "remote" {
        private["certificateAuthority"].as_str().map(str::to_owned)
    } else if local {
        db.query_row("SELECT json_extract(material,'$.Certificate') FROM acm_authority WHERE id=1", [], |r| r.get(0)).optional()?
    } else { None };
    let mut result = json!({
        "ListenerArn":listener["ListenerArn"],
        "VpcId":balancer["VpcId"],
        "Address":balancer["DNSName"],
        "Port":listener["Port"],
        "Protocol":listener["Protocol"],
        "CertificateAuthority":root,
    });
    if input.get("ListenerArn").is_none() {
        result["LoadBalancerArn"] = balancer["LoadBalancerArn"].clone();
        result["Type"] = balancer["Type"].clone();
    }
    Ok(result)
}

/// Resolve a listener and optional public trust root for private gateway TLS.
#[cfg(all(feature = "elbv2", feature = "discovery"))]
pub async fn gateway_listener_discovered(store: &crate::Store, ctx: &Context, input: &Value, services: Option<&crate::discovery::Discovery>) -> Result<Value, Error> {
    let mut listener = gateway_listener(store, ctx, input)?;
    if input["VerifyTls"] == true && listener.get("ListenerArn").is_some() && listener["CertificateAuthority"].is_null() {
        let remote = {
            let db = store.lock()?;
            let local: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='acm_authority')",[],|r|r.get(0))?;
            let (_, private) = load(&db,ctx,"listener",required(&listener,"ListenerArn")?)?;
            !local || private["certificateOwner"] == "remote"
        };
        if remote && let Some(services) = services && services.endpoint("acm").is_ok() {
            listener["CertificateAuthority"] = services.json(ctx,"acm","AwsEmulatedAcm.GetCertificateAuthority",&json!({})).await?["CertificateAuthority"].clone();
        }
    }
    Ok(listener)
}
