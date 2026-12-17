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
    let requested = input
        .get("capacityProviders")
        .map(|v| strings(v, 100))
        .transpose()?
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| vec!["FARGATE".into(), "FARGATE_SPOT".into()]);
    let mut providers = Vec::new();
    let mut failures = Vec::new();
    let mut seen = BTreeSet::new();
    for reference in requested {
        let name = if reference.starts_with("arn:") {
            resource_name(ctx, "capacity-provider", &reference).unwrap_or("")
        } else {
            &reference
        };
        if !matches!(name, "FARGATE" | "FARGATE_SPOT") {
            if seen.insert(reference.clone()) {
                failures.push(json!({"arn":reference,"reason":"MISSING"}));
            }
            continue;
        }
        if !seen.insert(name.to_owned())
            || selected_cluster.as_ref().is_some_and(|cluster| {
                !cluster["capacityProviders"]
                    .as_array()
                    .is_some_and(|values| values.iter().any(|v| v == name))
            })
        {
            continue;
        }
        let mut provider = json!({"capacityProviderArn":arn(ctx,"capacity-provider",name),"name":name,"status":"ACTIVE","type":name});
        if include.contains(&"TAGS") {
            provider["tags"] = json!([]);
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

pub(super) fn validate(cluster: &Value, value: &Value) -> Result<(), Error> {
    let strategy = value
        .as_array()
        .filter(|v| v.len() <= 20)
        .ok_or_else(|| invalid("Invalid capacity provider strategy"))?;
    let mut seen = BTreeSet::new();
    let mut bases = 0;
    let mut weight = false;
    for member in strategy {
        let name = required(member, "capacityProvider")?;
        if !matches!(name, "FARGATE" | "FARGATE_SPOT") {
            return Err(Error::unsupported("Custom ECS capacity providers"));
        }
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

pub(super) fn resolve(cluster: &Value, input: &Value) -> Result<Value, Error> {
    if let Some(strategy) = input.get("capacityProviderStrategy") {
        validate(cluster, strategy)?;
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
    validate(cluster, &strategy)?;
    Ok(strategy)
}

pub(super) fn launch(input: &Value) -> &str {
    if input["capacityProviderStrategy"]
        .as_array()
        .is_some_and(|v| !v.is_empty())
    {
        "FARGATE"
    } else {
        input["launchType"].as_str().unwrap_or("EC2")
    }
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
