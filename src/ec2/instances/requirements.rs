use super::*;

fn list(input: &Value, name: &str, allowed: &[&str], max: usize) -> Result<Vec<String>, Error> {
    let mut result = Vec::new();
    let prefix = format!("{name}.");
    for (key, value) in input.as_object().into_iter().flatten() {
        if key != name && !key.starts_with(&prefix) {
            continue;
        }
        if key
            .strip_prefix(&prefix)
            .and_then(|index| index.parse::<usize>().ok())
            .is_none_or(|i| i == 0)
        {
            return Err(invalid(&format!("Invalid {name} index")));
        }
        let item = value
            .as_str()
            .filter(|v| !v.is_empty() && (allowed.is_empty() || allowed.contains(v)))
            .ok_or_else(|| invalid(&format!("Invalid {name}")))?;
        result.push(item.to_owned());
    }
    if result.len() > max {
        return Err(invalid(&format!("Too many {name} values")));
    }
    Ok(result)
}

fn range(
    input: &Value,
    name: &str,
    integer: bool,
    required_min: bool,
) -> Result<(f64, f64), Error> {
    let mut bounds = [0.0, f64::INFINITY];
    for (index, bound) in ["Min", "Max"].iter().enumerate() {
        let key = format!("{name}.{bound}");
        if let Some(value) = input.get(&key) {
            let raw = value
                .as_str()
                .ok_or_else(|| invalid(&format!("Invalid {key}")))?;
            let number = if integer {
                raw.parse::<u32>()
                    .ok()
                    .filter(|n| *n <= i32::MAX as u32)
                    .map(f64::from)
            } else {
                raw.parse::<f64>().ok()
            }
            .filter(|number| number.is_finite() && *number >= 0.0)
            .ok_or_else(|| invalid(&format!("Invalid {key}")))?;
            bounds[index] = number;
        } else if index == 0 && required_min {
            return Err(Error::new("MissingParameter", format!("{key} is required")));
        }
    }
    if bounds[0] > bounds[1] {
        return Err(invalid(&format!("{name}.Min exceeds Max")));
    }
    Ok((bounds[0], bounds[1]))
}

fn mode<'a>(input: &'a Value, name: &str, default: &'a str) -> Result<&'a str, Error> {
    match input.get(name) {
        None => Ok(default),
        Some(value) => value
            .as_str()
            .filter(|value| matches!(*value, "included" | "excluded" | "required"))
            .ok_or_else(|| invalid(&format!("Invalid {name}"))),
    }
}

pub(super) fn handle(ctx: &Context, input: &Value) -> Result<Value, Error> {
    let architectures = list(
        input,
        "ArchitectureType",
        &["i386", "x86_64", "arm64", "x86_64_mac", "arm64_mac"],
        3,
    )?;
    let virtualization = list(input, "VirtualizationType", &["hvm", "paravirtual"], 2)?;
    if architectures.is_empty() || virtualization.is_empty() {
        return Err(Error::new(
            "MissingParameter",
            "ArchitectureTypes and VirtualizationTypes are required",
        ));
    }
    let requirements: Value = Value::Object(
        input
            .as_object()
            .into_iter()
            .flatten()
            .filter_map(|(key, value)| {
                key.strip_prefix("InstanceRequirements.")
                    .map(|key| (key.to_owned(), value.clone()))
            })
            .collect(),
    );
    let numeric = [
        ("VCpuCount", true, true),
        ("MemoryMiB", true, true),
        ("MemoryGiBPerVCpu", false, false),
        ("NetworkInterfaceCount", true, false),
        ("TotalLocalStorageGB", false, false),
        ("AcceleratorCount", true, false),
        ("AcceleratorTotalMemoryMiB", true, false),
    ];
    let ranges = numeric
        .iter()
        .map(|(name, integer, required)| range(&requirements, name, *integer, *required))
        .collect::<Result<Vec<_>, _>>()?;
    let manufacturers = list(
        &requirements,
        "CpuManufacturer",
        &["intel", "amd", "amazon-web-services", "apple"],
        usize::MAX,
    )?;
    let generations = list(
        &requirements,
        "InstanceGeneration",
        &["current", "previous"],
        usize::MAX,
    )?;
    let storage_types = list(
        &requirements,
        "LocalStorageType",
        &["hdd", "ssd"],
        usize::MAX,
    )?;
    let accelerators = list(
        &requirements,
        "AcceleratorType",
        &["gpu", "fpga", "inference", "media"],
        usize::MAX,
    )?;
    let vendors = list(
        &requirements,
        "AcceleratorManufacturer",
        &["amazon-web-services", "amd", "nvidia", "xilinx", "habana"],
        usize::MAX,
    )?;
    let devices = list(
        &requirements,
        "AcceleratorName",
        &[
            "a100",
            "inferentia",
            "k520",
            "k80",
            "m60",
            "radeon-pro-v520",
            "t4",
            "vu9p",
            "v100",
            "a10g",
            "h100",
            "t4g",
            "l40s",
            "l4",
            "gaudi-hl-205",
            "inferentia2",
            "trainium",
            "trainium2",
            "u30",
        ],
        usize::MAX,
    )?;
    let allowed = list(&requirements, "AllowedInstanceType", &[], 400)?;
    let excluded = list(&requirements, "ExcludedInstanceType", &[], 400)?;
    if !allowed.is_empty() && !excluded.is_empty() {
        return Err(Error::new(
            "InvalidParameterCombination",
            "AllowedInstanceTypes and ExcludedInstanceTypes cannot be combined",
        ));
    }
    let patterns = |items: Vec<String>| {
        items
            .into_iter()
            .map(|pattern| {
                if pattern.len() > 30
                    || !pattern
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'*'))
                {
                    return Err(invalid("Invalid instance type pattern"));
                }
                let mut last_star = false;
                let mut pattern = pattern;
                pattern.retain(|c| {
                    let repeated = c == '*' && last_star;
                    last_star = c == '*';
                    !repeated
                });
                glob::Pattern::new(&pattern).map_err(|_| invalid("Invalid instance type pattern"))
            })
            .collect::<Result<Vec<_>, _>>()
    };
    let allowed = patterns(allowed)?;
    let excluded = patterns(excluded)?;
    let bare = mode(&requirements, "BareMetal", "excluded")?;
    let burst = mode(&requirements, "BurstablePerformance", "excluded")?;
    let local = mode(&requirements, "LocalStorage", "included")?;
    for name in ["RequireHibernateSupport", "RequireEncryptionInTransit"] {
        match requirements.get(name).map(|value| value.as_str()) {
            None | Some(Some("false")) => {}
            Some(Some("true")) => return Err(Error::unsupported(name)),
            _ => return Err(invalid(&format!("Invalid {name}"))),
        }
    }
    for key in requirements
        .as_object()
        .into_iter()
        .flatten()
        .map(|(key, _)| key)
    {
        let (name, field) = key.split_once('.').unwrap_or((key, ""));
        if numeric.iter().any(|(numeric, _, _)| *numeric == name) {
            if !matches!(field, "Min" | "Max") {
                return Err(invalid(&format!("Invalid {key}")));
            }
        } else if !matches!(
            name,
            "CpuManufacturer"
                | "InstanceGeneration"
                | "LocalStorageType"
                | "AcceleratorType"
                | "AcceleratorManufacturer"
                | "AcceleratorName"
                | "AllowedInstanceType"
                | "ExcludedInstanceType"
        ) && !(field.is_empty()
            && matches!(
                name,
                "BareMetal"
                    | "BurstablePerformance"
                    | "LocalStorage"
                    | "RequireHibernateSupport"
                    | "RequireEncryptionInTransit"
            ))
        {
            return Err(Error::unsupported(&format!("Instance requirement {key}")));
        }
    }
    for key in input.as_object().into_iter().flatten().map(|(key, _)| key) {
        if !key.starts_with("InstanceRequirements.")
            && !key.starts_with("ArchitectureType.")
            && !key.starts_with("VirtualizationType.")
            && !matches!(
                key.as_str(),
                "Action" | "Version" | "DryRun" | "MaxResults" | "NextToken"
            )
        {
            return Err(Error::unsupported(&format!(
                "GetInstanceTypesFromInstanceRequirements parameter {key}"
            )));
        }
    }
    let limit = match input.get("MaxResults") {
        None => 1000,
        Some(value) => value
            .as_str()
            .and_then(|value| value.parse::<usize>().ok())
            .filter(|limit| (1..=1000).contains(limit))
            .ok_or_else(|| invalid("MaxResults must be between 1 and 1000"))?,
    };
    // The local catalog has only virtual, EBS-only, nonaccelerated x86 HVM types.
    // Current-generation classification agrees with DescribeInstanceTypes.
    let items: Vec<Value> = types::TYPES
        .iter()
        .filter(|kind| {
            architectures.iter().any(|arch| arch == "x86_64")
                && virtualization.iter().any(|virt| virt == "hvm")
                && (generations.is_empty()
                    || generations.iter().any(|generation| generation == "current"))
                && (manufacturers.is_empty()
                    || manufacturers
                        .iter()
                        .any(|manufacturer| manufacturer == kind.manufacturer()))
                && storage_types.is_empty()
                && accelerators.is_empty()
                && vendors.is_empty()
                && devices.is_empty()
                && bare != "required"
                && local != "required"
                && (burst == "included" || kind.burstable() == (burst == "required"))
                && (allowed.is_empty() || allowed.iter().any(|pattern| pattern.matches(kind.name)))
                && !excluded.iter().any(|pattern| pattern.matches(kind.name))
                && [
                    f64::from(kind.cpus),
                    kind.memory as f64,
                    kind.memory as f64 / 1024.0 / f64::from(kind.cpus),
                    f64::from(kind.interfaces),
                    0.0,
                    0.0,
                    0.0,
                ]
                .iter()
                .zip(&ranges)
                .all(|(value, (min, max))| value >= min && value <= max)
        })
        .map(|kind| json!({"instanceType":kind.name}))
        .collect();
    let scope = format!(
        "{:x}",
        sha2::Sha256::digest(
            json!([
                ctx.account,
                ctx.region,
                "GetInstanceTypesFromInstanceRequirements",
                architectures,
                virtualization,
                requirements
            ])
            .to_string()
        )
    );
    super::type_page(input, scope, limit, "instanceTypeSet", &items)
}
