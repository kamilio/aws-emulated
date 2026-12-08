//! Validate and change the listener actions owned by an ECS deployment.
use super::*;

fn route(db: &Connection, ctx: &Context, arn: &str) -> Result<(Value, Value, Value), Error> {
    if arn.contains(":listener/") {
        let (listener, private) = load(db, ctx, "listener", arn)?;
        return Ok((listener.clone(), private, listener));
    }
    let (rule, private) = load(db, ctx, "rule", arn)?;
    let (listener, _) = load(db, ctx, "listener", required(&private, "listener")?)?;
    Ok((rule, private, listener))
}

pub fn validate(db: &Connection, ctx: &Context, bindings: &Value, vpc: &str) -> Result<(), Error> {
    let bindings = bindings
        .as_array()
        .filter(|v| !v.is_empty() && v.len() <= 5)
        .ok_or_else(|| invalid("Specify one to five deployment load balancers"))?;
    let mut groups = BTreeSet::new();
    let mut routes = BTreeSet::new();
    for binding in bindings {
        let advanced = &binding["advancedConfiguration"];
        if advanced.as_object().is_none_or(|v| {
            v.keys().any(|k| {
                !matches!(
                    k.as_str(),
                    "roleArn"
                        | "alternateTargetGroupArn"
                        | "productionListenerRule"
                        | "testListenerRule"
                )
            })
        }) {
            return Err(invalid("Invalid advanced load balancer configuration"));
        }
        let role = required(advanced, "roleArn")?;
        if role
            .strip_prefix(&format!(
                "arn:{}:iam::{}:role/",
                ctx.partition(),
                ctx.account
            ))
            .is_none_or(|v| {
                v.is_empty() || v.ends_with('/') || v.bytes().any(|b| !(33..=126).contains(&b))
            })
        {
            return Err(invalid(
                "The deployment role must belong to the service account",
            ));
        }
        let names = [
            required(binding, "targetGroupArn")?,
            required(advanced, "alternateTargetGroupArn")?,
        ];
        let mut targets = Vec::new();
        for name in names {
            if !groups.insert(name) {
                return Err(invalid("Deployment target groups must be distinct"));
            }
            let (target, private) = load(db, ctx, "targetgroup", name)?;
            if target["TargetType"] != "ip" || target["VpcId"] != vpc {
                return Err(invalid(
                    "Deployment target groups must use IP targets in the task VPC",
                ));
            }
            if private["attributes"]["stickiness.enabled"] == "true" {
                return Err(Error::unsupported(
                    "ECS traffic shifting with sticky target groups",
                ));
            }
            targets.push(target);
        }
        let mut owner = Value::Null;
        for field in ["productionListenerRule", "testListenerRule"] {
            if field == "testListenerRule" && advanced.get(field).is_none() {
                continue;
            }
            let id = required(advanced, field)?;
            let (selected, _, listener) = route(db, ctx, id)?;
            let canonical =
                if selected.get("ListenerArn").is_some() || selected["IsDefault"] == true {
                    required(&listener, "ListenerArn")?
                } else {
                    id
                };
            if !routes.insert(canonical.to_owned()) {
                return Err(invalid("Deployment listener routes must be distinct"));
            }
            let (lb, _) = load(
                db,
                ctx,
                "loadbalancer",
                required(&listener, "LoadBalancerArn")?,
            )?;
            if lb["VpcId"] != vpc || !owner.is_null() && owner != lb["LoadBalancerArn"] {
                return Err(invalid(
                    "Production and test routes must share a load balancer in the task VPC",
                ));
            }
            owner = lb["LoadBalancerArn"].clone();
            for target in &targets {
                if associations(db, ctx, required(target, "TargetGroupArn")?)?
                    .iter()
                    .any(|arn| owner != *arn)
                {
                    return Err(invalid(
                        "Deployment target groups must belong to the configured load balancer",
                    ));
                }
            }
            let actions = &selected[if selected.get("ListenerArn").is_some() {
                "DefaultActions"
            } else {
                "Actions"
            }];
            if actions.as_array().is_none_or(|v| v.len() != 1)
                || actions[0]["Type"] != "forward"
                || forward_groups(&actions[0]).is_empty()
                || forward_groups(&actions[0])
                    .iter()
                    .any(|(group, _)| !names.contains(group))
            {
                return Err(invalid(
                    "Deployment routes must forward only to their configured target groups",
                ));
            }
            if actions[0]["ForwardConfig"]["TargetGroupStickinessConfig"]["Enabled"] == true {
                return Err(Error::unsupported(
                    "ECS traffic shifting with sticky listener routes",
                ));
            }
            for target in &targets {
                let network = matches!(target["Protocol"].as_str(), Some("TCP" | "TLS"));
                if network != (lb["Type"] == "network")
                    || listener["Protocol"] == "TCP" && target["Protocol"] != "TCP"
                {
                    return Err(invalid(
                        "Deployment target protocols must match their listeners",
                    ));
                }
            }
            if lb["Type"] == "network" && targets[0]["Protocol"] != targets[1]["Protocol"] {
                return Err(invalid(
                    "Network deployment target groups must use the same protocol",
                ));
            }
        }
    }
    Ok(())
}

fn set(db: &Connection, ctx: &Context, arn: &str, groups: Value) -> Result<(), Error> {
    let (mut selected, private, mut listener) = route(db, ctx, arn)?;
    let listener_route = selected.get("ListenerArn").is_some();
    let field = if listener_route {
        "DefaultActions"
    } else {
        "Actions"
    };
    let mut action = selected[field][0].clone();
    action
        .as_object_mut()
        .ok_or_else(|| invalid("Invalid deployment forward action"))?
        .remove("TargetGroupArn");
    action["ForwardConfig"]["TargetGroups"] = groups;
    selected[field] = json!([action.clone()]);
    if listener_route || selected["IsDefault"] == true {
        listener["DefaultActions"] = json!([action]);
        let (_, listener_private) = load(db, ctx, "listener", required(&listener, "ListenerArn")?)?;
        save(db, ctx, "listener", &listener, &listener_private)?;
        for (mut rule, rule_private) in resources(db, ctx, "rule")? {
            if rule_private["listener"] == listener["ListenerArn"] && rule["IsDefault"] == true {
                rule["Actions"] = listener["DefaultActions"].clone();
                save(db, ctx, "rule", &rule, &rule_private)?;
            }
        }
    } else {
        save(db, ctx, "rule", &selected, &private)?;
    }
    Ok(())
}

/// The caller owns a transaction so every production/test route changes together.
pub fn apply(
    db: &Connection,
    ctx: &Context,
    bindings: &Value,
    vpc: &str,
    input: &Value,
) -> Result<(), Error> {
    validate(db, ctx, bindings, vpc)?;
    let alternate = input["alternate"]
        .as_bool()
        .ok_or_else(|| invalid("alternate must be a boolean"))?;
    let test = input["test"]
        .as_bool()
        .ok_or_else(|| invalid("test must be a boolean"))?;
    let weight = input["weight"]
        .as_u64()
        .filter(|v| *v <= 1000)
        .ok_or_else(|| invalid("Traffic weight must be from 0 to 1000"))?;
    let (new, old) = match weight {
        0 => (0, 1),
        1000 => (1, 0),
        value => (value, 1000 - value),
    };
    for binding in bindings.as_array().expect("validated bindings") {
        let advanced = &binding["advancedConfiguration"];
        let primary = &binding["targetGroupArn"];
        let secondary = &advanced["alternateTargetGroupArn"];
        let (source, target) = if alternate {
            (primary, secondary)
        } else {
            (secondary, primary)
        };
        set(
            db,
            ctx,
            required(advanced, "productionListenerRule")?,
            json!([
            {"TargetGroupArn":source,"Weight":old},{"TargetGroupArn":target,"Weight":new}]),
        )?;
        if let Some(route) = advanced.get("testListenerRule") {
            set(
                db,
                ctx,
                route
                    .as_str()
                    .ok_or_else(|| invalid("Invalid test listener"))?,
                json!([
                {"TargetGroupArn":source,"Weight":if test {0} else {1}},
                {"TargetGroupArn":target,"Weight":if test {1} else {0}}]),
            )?;
        }
    }
    Ok(())
}

fn route_ids(db: &Connection, ctx: &Context, bindings: &Value) -> Result<BTreeSet<String>, Error> {
    let mut routes = BTreeSet::new();
    for binding in bindings.as_array().into_iter().flatten() {
        for field in ["productionListenerRule", "testListenerRule"] {
            if let Some(id) = binding["advancedConfiguration"][field].as_str() {
                let (selected, _, listener) = match route(db, ctx, id) {
                    Ok(value) => value,
                    // Deleted routes do not block unrelated services. Their owner
                    // still fails full binding validation before any traffic change.
                    Err(error)
                        if matches!(error.code.as_str(), "ListenerNotFound" | "RuleNotFound") =>
                    {
                        routes.insert(id.to_owned());
                        continue;
                    }
                    Err(error) => return Err(error),
                };
                routes.insert(
                    if selected.get("ListenerArn").is_some() || selected["IsDefault"] == true {
                        required(&listener, "ListenerArn")?.to_owned()
                    } else {
                        id.to_owned()
                    },
                );
            }
        }
    }
    Ok(routes)
}

/// A different service must not take over a route while its ECS reference is active.
pub fn validate_owner(
    db: &Connection,
    ctx: &Context,
    owner: &str,
    bindings: &Value,
) -> Result<(), Error> {
    let routes = route_ids(db, ctx, bindings)?;
    let mut query = db.prepare("SELECT request FROM elbv2_ecs_references WHERE account=?1 AND region=?2 AND owner!=?3 AND released=0")?;
    let mut rows = query
        .query_map(params![ctx.account, ctx.region, owner], |r| {
            r.get::<_, String>(0)
        })?
        .collect::<Result<Vec<_>, _>>()?;
    let local: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='ecs_services')",
        [],
        |r| r.get(0),
    )?;
    if local {
        let mut services = db.prepare("SELECT json_object('bindings',json_extract(document,'$.loadBalancers')) FROM ecs_services WHERE account=?1 AND region=?2 AND arn!=?3 AND json_extract(document,'$.status')!='INACTIVE'")?;
        rows.extend(
            services
                .query_map(params![ctx.account, ctx.region, owner], |r| {
                    r.get::<_, String>(0)
                })?
                .collect::<Result<Vec<_>, _>>()?,
        );
    }
    for row in rows {
        let saved: Value = serde_json::from_str(&row)?;
        if !routes.is_disjoint(&route_ids(db, ctx, &saved["bindings"])?) {
            return Err(Error::new(
                "ResourceInUse",
                "A deployment listener route is owned by another ECS service",
            ));
        }
    }
    Ok(())
}
