use super::*;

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
