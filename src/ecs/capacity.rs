use super::*;

pub(super) fn describe(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let include = includes(input, &["TAGS"])?;
    let limit = input.get("maxResults").map_or(Ok(10), |v| {
        v.as_u64()
            .filter(|v| *v > 0 && *v <= 10)
            .ok_or_else(|| invalid("maxResults must be between 1 and 10"))
    })?;
    let selected_cluster = input
        .get("cluster")
        .map(|_| cluster(db, ctx, required(input, "cluster")?))
        .transpose()?;
    let mut defaults = vec!["FARGATE".to_owned(), "FARGATE_SPOT".to_owned()];
    let mut stmt = db.prepare("SELECT document FROM ecs_capacity_providers WHERE account=?1 AND region=?2 AND json_extract(document,'$.status')='ACTIVE'")?;
    for raw in stmt.query_map(params![ctx.account, ctx.region], |r| r.get::<_, String>(0))? {
        let doc: Value = serde_json::from_str(&raw?)?;
        defaults.push(required(&doc, "name")?.to_owned());
    }
    let requested = input
        .get("capacityProviders")
        .map(|v| strings(v, 100))
        .transpose()?
        .filter(|v| !v.is_empty())
        .unwrap_or(defaults);
    let mut providers = Vec::new();
    let mut failures = Vec::new();
    let mut seen = BTreeSet::new();
    for reference in requested {
        let name = if reference.starts_with("arn:") {
            resource_name(ctx, "capacity-provider", &reference).unwrap_or("")
        } else {
            &reference
        };
        let mut provider = if matches!(name, "FARGATE" | "FARGATE_SPOT") {
            json!({"capacityProviderArn":arn(ctx,"capacity-provider",name),"name":name,"status":"ACTIVE","type":name,"tags":[]})
        } else {
            match load(db, ctx, &reference) {
                Ok(value) => value,
                Err(error) if error.code == "ClientException" => {
                    if seen.insert(reference.clone()) {
                        failures.push(json!({"arn":reference,"reason":"MISSING"}));
                    }
                    continue;
                }
                Err(error) => return Err(error),
            }
        };
        if !seen.insert(name.to_owned())
            || selected_cluster.as_ref().is_some_and(|cluster| {
                !cluster["capacityProviders"]
                    .as_array()
                    .is_some_and(|values| values.iter().any(|v| v == name))
            })
        {
            continue;
        }
        if !include.contains(&"TAGS") {
            provider.as_object_mut().unwrap().remove("tags");
        }
        providers.push(provider);
    }
    providers.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
    let mut request = input.clone();
    request["maxResults"] = json!(limit);
    let mut result = page(
        ctx,
        "DescribeCapacityProviders",
        &request,
        "capacityProviders",
        providers,
    )?;
    result["failures"] = json!(failures);
    Ok(result)
}

pub(super) fn validate(
    db: &Connection,
    ctx: &Context,
    cluster: &Value,
    value: &Value,
) -> Result<(), Error> {
    let strategy = value
        .as_array()
        .filter(|v| v.len() <= 20)
        .ok_or_else(|| invalid("Invalid capacity provider strategy"))?;
    let mut seen = BTreeSet::new();
    let mut bases = 0;
    let mut weight = false;
    let mut kind = None;
    for member in strategy {
        let name = required(member, "capacityProvider")?;
        let current = if matches!(name, "FARGATE" | "FARGATE_SPOT") {
            "FARGATE"
        } else if load(db, ctx, name)?["type"] == "MANAGED_INSTANCES" {
            "MANAGED_INSTANCES"
        } else {
            "EC2"
        };
        if kind.is_some_and(|kind| kind != current) {
            return Err(invalid(
                "Capacity provider strategy cannot mix compute types",
            ));
        }
        kind = Some(current);

        if !cluster["capacityProviders"]
            .as_array()
            .is_some_and(|v| v.iter().any(|v| v == name))
            || !seen.insert(name)
        {
            return Err(invalid(
                "Strategy providers must be unique and associated with the cluster",
            ));
        }
        for (field, max) in [("weight", 1000), ("base", 100000)] {
            if member
                .get(field)
                .is_some_and(|v| !v.as_u64().is_some_and(|v| v <= max))
            {
                return Err(invalid("Invalid capacity provider weight or base"));
            }
        }
        bases += usize::from(member["base"].as_u64().unwrap_or(0) > 0);
        weight |= member["weight"].as_u64().unwrap_or(0) > 0;
    }
    if bases > 1 || (!strategy.is_empty() && !weight) {
        return Err(invalid(
            "A strategy needs a positive weight and at most one base",
        ));
    }
    Ok(())
}

pub(super) fn resolve(
    db: &Connection,
    ctx: &Context,
    cluster: &Value,
    input: &Value,
) -> Result<Value, Error> {
    if let Some(strategy) = input.get("capacityProviderStrategy") {
        validate(db, ctx, cluster, strategy)?;
        if strategy.as_array().is_some_and(|v| !v.is_empty()) {
            if input.get("launchType").is_some() {
                return Err(invalid(
                    "Specify launchType or capacityProviderStrategy, not both",
                ));
            }
            return Ok(strategy.clone());
        }
    }
    if input.get("launchType").is_some() {
        return Ok(json!([]));
    }
    let strategy = cluster
        .get("defaultCapacityProviderStrategy")
        .cloned()
        .unwrap_or(json!([]));
    validate(db, ctx, cluster, &strategy)?;
    Ok(strategy)
}

pub(super) fn launch<'a>(
    db: &Connection,
    ctx: &Context,
    input: &'a Value,
) -> Result<&'a str, Error> {
    if let Some(provider) = input["capacityProviderStrategy"]
        .as_array()
        .and_then(|v| v.first())
    {
        let name = required(provider, "capacityProvider")?;
        return Ok(if matches!(name, "FARGATE" | "FARGATE_SPOT") {
            "FARGATE"
        } else if load(db, ctx, name)?["type"] == "MANAGED_INSTANCES" {
            "MANAGED_INSTANCES"
        } else {
            "EC2"
        });
    }
    Ok(input["launchType"].as_str().unwrap_or("EC2"))
}

pub(super) fn choose(strategy: &[Value], counts: &[u64]) -> usize {
    if let Some(index) = strategy
        .iter()
        .enumerate()
        .position(|(index, member)| counts[index] < member["base"].as_u64().unwrap_or(0))
    {
        return index;
    }
    // Compare weighted next-slot ratios with integers. Base tasks are excluded
    // from the weighted remainder, including after a restart or replacement.
    strategy
        .iter()
        .enumerate()
        .filter(|(_, v)| v["weight"].as_u64().unwrap_or(0) > 0)
        .min_by(|(left, a), (right, b)| {
            let a_next = counts[*left].saturating_sub(a["base"].as_u64().unwrap_or(0)) + 1;
            let b_next = counts[*right].saturating_sub(b["base"].as_u64().unwrap_or(0)) + 1;
            (a_next * b["weight"].as_u64().unwrap_or(0))
                .cmp(&(b_next * a["weight"].as_u64().unwrap_or(0)))
        })
        .map(|(index, _)| index)
        .expect("validated positive strategy weight")
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn base_precedes_weights_and_does_not_distort_the_remainder() {
        let strategy = vec![
            json!({"capacityProvider":"FARGATE","base":2,"weight":1}),
            json!({"capacityProvider":"FARGATE_SPOT","weight":3}),
        ];
        let mut counts = vec![0, 0];
        for _ in 0..2 {
            let selected = choose(&strategy, &counts);
            assert_eq!(selected, 0);
            counts[selected] += 1;
        }
        for _ in 0..40 {
            let selected = choose(&strategy, &counts);
            counts[selected] += 1;
        }
        assert_eq!(counts, vec![12, 30]);
        counts[1] -= 1;
        assert_eq!(choose(&strategy, &counts), 1);
        let strategy = vec![json!({"base":2,"weight":0}), json!({"weight":1})];
        assert_eq!(choose(&strategy, &[1, 4]), 0);
        assert_eq!(choose(&strategy, &[2, 4]), 1);
    }
}

pub(super) fn load(db: &Connection, ctx: &Context, reference: &str) -> Result<Value, Error> {
    let id = if reference.starts_with("arn:") {
        reference.to_owned()
    } else {
        arn(ctx, "capacity-provider", reference)
    };
    let raw: Option<String> = db
        .query_row(
            "SELECT document FROM ecs_capacity_providers WHERE account=?1 AND region=?2 AND arn=?3",
            params![ctx.account, ctx.region, id],
            |r| r.get(0),
        )
        .optional()?;
    Ok(serde_json::from_str(&raw.ok_or_else(|| {
        Error::new("ClientException", "Capacity provider not found")
    })?)?)
}
pub(super) fn save(db: &Connection, ctx: &Context, doc: &Value) -> Result<(), Error> {
    db.execute("INSERT INTO ecs_capacity_providers(account,region,arn,document) VALUES(?1,?2,?3,?4) ON CONFLICT(account,region,arn) DO UPDATE SET document=excluded.document",params![ctx.account,ctx.region,required(doc,"capacityProviderArn")?,doc.to_string()])?;
    Ok(())
}
fn asg(config: &Value, old: Option<&Value>) -> Result<Value, Error> {
    if !config.is_object() {
        return Err(invalid("autoScalingGroupProvider must be an object"));
    }
    let mut out = old.cloned().unwrap_or(json!({"managedScaling":{"status":"DISABLED","targetCapacity":100,"minimumScalingStepSize":1,"maximumScalingStepSize":10000,"instanceWarmupPeriod":300},"managedTerminationProtection":"DISABLED","managedDraining":"ENABLED"}));
    for (key, value) in config.as_object().unwrap() {
        if key == "managedScaling" {
            let fields = value
                .as_object()
                .ok_or_else(|| invalid("managedScaling must be an object"))?;
            for (key, value) in fields {
                out["managedScaling"][key] = value.clone();
            }
        } else {
            out[key] = value.clone();
        }
    }
    required(&out, "autoScalingGroupArn")?;
    if old.is_some() && config.get("autoScalingGroupArn").is_some() {
        return Err(invalid("Auto Scaling group cannot be changed"));
    }
    for (value, field) in [
        (&out, "managedTerminationProtection"),
        (&out, "managedDraining"),
        (&out["managedScaling"], "status"),
    ] {
        if !matches!(value[field].as_str(), Some("ENABLED" | "DISABLED")) {
            return Err(invalid(format!("Invalid {field}")));
        }
    }
    for (key, min, max) in [
        ("targetCapacity", 1, 100),
        ("minimumScalingStepSize", 1, 10000),
        ("maximumScalingStepSize", 1, 10000),
        ("instanceWarmupPeriod", 0, 10000),
    ] {
        if !out["managedScaling"][key]
            .as_u64()
            .is_some_and(|v| v >= min && v <= max)
        {
            return Err(invalid(format!("Invalid {key}")));
        }
    }
    if out["managedScaling"]["minimumScalingStepSize"].as_u64()
        > out["managedScaling"]["maximumScalingStepSize"].as_u64()
    {
        return Err(invalid("Minimum scaling step exceeds maximum"));
    }
    if out["managedTerminationProtection"] == "ENABLED"
        && out["managedScaling"]["status"] != "ENABLED"
    {
        return Err(invalid(
            "Managed termination protection requires managed scaling",
        ));
    }
    Ok(out)
}
pub(super) fn change(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let reference = required(
        input,
        if action == "DeleteCapacityProvider" {
            "capacityProvider"
        } else {
            "name"
        },
    )?;
    let name = if reference.starts_with("arn:") {
        resource_name(ctx, "capacity-provider", reference)
            .ok_or_else(|| invalid("Invalid capacity provider ARN"))?
    } else {
        reference
    };
    if matches!(name, "FARGATE" | "FARGATE_SPOT") {
        return Err(invalid("Built-in capacity providers cannot be modified"));
    }
    let mut doc = if action == "CreateCapacityProvider" {
        valid_name(name, 255)?;
        if ["aws", "ecs", "fargate"]
            .iter()
            .any(|prefix| name.to_ascii_lowercase().starts_with(prefix))
        {
            return Err(invalid("Reserved capacity provider name prefix"));
        }
        let existing = match load(db, ctx, name) {
            Ok(value) => Some(value),
            Err(error) if error.code == "ClientException" => None,
            Err(error) => return Err(error),
        };
        if existing.is_some_and(|v| v["status"] != "INACTIVE") {
            return Err(Error::new(
                "ClientException",
                "Capacity provider already exists",
            ));
        }
        json!({"name":name,"capacityProviderArn":arn(ctx,"capacity-provider",name),"status":"ACTIVE","type":"EC2_AUTOSCALING","tags":input.get("tags").map(tags).transpose()?.unwrap_or(json!([]))})
    } else {
        load(db, ctx, reference)?
    };
    let managed =
        input.get("managedInstancesProvider").is_some() || doc["type"] == "MANAGED_INSTANCES";
    let selected = input
        .get("cluster")
        .map(|_| cluster(db, ctx, required(input, "cluster")?))
        .transpose()?;
    if managed {
        let cluster = selected
            .as_ref()
            .ok_or_else(|| invalid("Managed Instances requires cluster"))?;
        if cluster["status"] != "ACTIVE" {
            return Err(invalid("Managed Instances requires an active cluster"));
        }
        if doc
            .get("cluster")
            .is_some_and(|v| v != &cluster["clusterArn"])
        {
            return Err(invalid("Capacity provider belongs to another cluster"));
        }
        if input.get("autoScalingGroupProvider").is_some()
            || (action != "CreateCapacityProvider" && doc["type"] != "MANAGED_INSTANCES")
        {
            return Err(invalid(
                "Capacity provider type cannot be changed or combined",
            ));
        }
    }
    if action == "DeleteCapacityProvider" {
        let associated: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM ecs_clusters,json_each(ecs_clusters.document,'$.capacityProviders') p WHERE account=?1 AND region=?2 AND json_extract(ecs_clusters.document,'$.status')='ACTIVE' AND p.value=?3)",params![ctx.account,ctx.region,name],|r|r.get(0))?;
        if associated {
            return Err(Error::new(
                "ResourceInUseException",
                "Disassociate the capacity provider from clusters before deleting it",
            ));
        }
        doc["status"] = json!("INACTIVE");
        doc["updateStatus"] = json!("DELETE_COMPLETE");
    } else {
        if doc["status"] != "ACTIVE" {
            return Err(invalid("Capacity provider is inactive"));
        }
        if managed {
            doc["managedInstancesProvider"] = managed_config(
                input
                    .get("managedInstancesProvider")
                    .ok_or_else(|| invalid("managedInstancesProvider is required"))?,
                doc.get("managedInstancesProvider"),
            )?;
            doc["type"] = json!("MANAGED_INSTANCES");
            doc["cluster"] = selected.as_ref().unwrap()["clusterArn"].clone();
        } else {
            let config = input
                .get("autoScalingGroupProvider")
                .ok_or_else(|| invalid("autoScalingGroupProvider is required"))?;
            doc["autoScalingGroupProvider"] = asg(config, doc.get("autoScalingGroupProvider"))?;
            let group = required(&doc["autoScalingGroupProvider"], "autoScalingGroupArn")?;
            let prefix = format!(
                "arn:{}:autoscaling:{}:{}:autoScalingGroup:",
                ctx.partition(),
                ctx.region,
                ctx.account
            );
            if group.starts_with("arn:")
                && (!group.starts_with(&prefix) || !group.contains(":autoScalingGroupName/"))
            {
                return Err(invalid(
                    "Auto Scaling group ARN must belong to this account and Region",
                ));
            }
            let used: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM ecs_capacity_providers WHERE account=?1 AND region=?2 AND arn!=?3 AND json_extract(document,'$.status')!='INACTIVE' AND json_extract(document,'$.autoScalingGroupProvider.autoScalingGroupArn')=?4)",params![ctx.account,ctx.region,required(&doc,"capacityProviderArn")?,group],|r|r.get(0))?;
            if used {
                return Err(invalid(
                    "Auto Scaling group already has a capacity provider",
                ));
            }
        }
        doc["updateStatus"] = json!(if action == "CreateCapacityProvider" {
            "CREATE_COMPLETE"
        } else {
            "UPDATE_COMPLETE"
        });
    }
    save(db, ctx, &doc)?;
    if action == "CreateCapacityProvider" && managed {
        let mut cluster = selected.unwrap();
        let providers = cluster["capacityProviders"].as_array_mut().unwrap();
        if !providers.iter().any(|v| v == name) {
            if providers.len() >= 20 {
                return Err(invalid(
                    "At most 20 capacity providers can be associated with a cluster",
                ));
            }
            providers.push(json!(name));
        }
        save_cluster(db, ctx, &cluster)?;
    }
    Ok(json!({"capacityProvider":doc}))
}

fn managed_config(input: &Value, old: Option<&Value>) -> Result<Value, Error> {
    let fields = input
        .as_object()
        .ok_or_else(|| invalid("managedInstancesProvider must be an object"))?;
    required(input, "infrastructureRoleArn")?;
    if !input["instanceLaunchTemplate"].is_object() {
        return Err(invalid("instanceLaunchTemplate is required"));
    }
    let mut value = old.cloned().unwrap_or(json!({"propagateTags":"NONE"}));
    for (key, field) in fields {
        if key == "instanceLaunchTemplate" {
            for (key, field) in field.as_object().expect("validated template") {
                if key == "networkConfiguration" {
                    let network = field
                        .as_object()
                        .ok_or_else(|| invalid("networkConfiguration must be an object"))?;
                    for (key, field) in network {
                        value["instanceLaunchTemplate"]["networkConfiguration"][key] =
                            field.clone();
                    }
                } else {
                    value["instanceLaunchTemplate"][key] = field.clone();
                }
            }
        } else {
            value[key] = field.clone();
        }
    }
    required(&value, "infrastructureRoleArn")?;
    let template = &value["instanceLaunchTemplate"];
    required(template, "ec2InstanceProfileArn")?;
    let network = &template["networkConfiguration"];
    if !network.is_object() || strings(&network["subnets"], 16)?.is_empty() {
        return Err(invalid("Managed Instances needs 1 to 16 subnets"));
    }
    if let Some(groups) = network.get("securityGroups") {
        strings(groups, 5)?;
    }
    for (key, allowed) in [
        ("monitoring", &["BASIC", "DETAILED"][..]),
        ("capacityOptionType", &["ON_DEMAND", "SPOT", "RESERVED"][..]),
    ] {
        if template
            .get(key)
            .is_some_and(|v| !v.as_str().is_some_and(|v| allowed.contains(&v)))
        {
            return Err(invalid(format!("Invalid {key}")));
        }
    }
    for key in [
        "instanceMetadataTagsPropagation",
        "fipsEnabled",
        "nitroEnclavesEnabled",
    ] {
        if template.get(key).is_some_and(|v| !v.is_boolean()) {
            return Err(invalid(format!("Invalid {key}")));
        }
    }
    if !matches!(
        value["propagateTags"].as_str(),
        Some("NONE" | "CAPACITY_PROVIDER")
    ) {
        return Err(invalid("Invalid propagateTags"));
    }
    if let Some(opt) = value.get("infrastructureOptimization") {
        if !opt.is_object()
            || opt.get("scaleInAfter").is_some_and(|v| {
                !v.is_null() && !v.as_i64().is_some_and(|v| (-1..=3600).contains(&v))
            })
        {
            return Err(invalid("Invalid infrastructureOptimization"));
        }
    }
    if let Some(repair) = value.get("autoRepairConfiguration") {
        if !repair.is_object()
            || repair
                .get("actionsStatus")
                .is_some_and(|v| !matches!(v.as_str(), Some("ENABLED" | "DISABLED")))
        {
            return Err(invalid("Invalid autoRepairConfiguration"));
        }
    }
    Ok(value)
}
