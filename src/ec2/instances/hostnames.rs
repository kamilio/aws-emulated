use super::*;

pub(in crate::ec2) fn options(
    previous: &Value,
    kind: Option<&str>,
    a: Option<&str>,
    aaaa: Option<&str>,
) -> Result<Value, Error> {
    let mut result = previous.clone();
    let kind = kind
        .or_else(|| previous["hostnameType"].as_str())
        .unwrap_or("ip-name");
    if !matches!(kind, "ip-name" | "resource-name") {
        return Err(invalid("Invalid private DNS hostname type"));
    }
    result["hostnameType"] = json!(kind);
    for (key, value) in [
        ("enableResourceNameDnsARecord", a),
        ("enableResourceNameDnsAAAARecord", aaaa),
    ] {
        result[key] = json!(
            value
                .map(boolean)
                .transpose()?
                .unwrap_or(previous[key] == true)
        );
    }
    Ok(result)
}

pub(in crate::ec2) fn launch(previous: &Value, input: &Value) -> Result<Value, Error> {
    options(
        previous,
        input["PrivateDnsNameOptions.HostnameType"].as_str(),
        input["PrivateDnsNameOptions.EnableResourceNameDnsARecord"].as_str(),
        input["PrivateDnsNameOptions.EnableResourceNameDnsAAAARecord"].as_str(),
    )
}

pub(super) fn apply(instance: &mut Value, region: &str, options: Value) {
    let ip = text(instance, "privateIpAddress");
    if options["hostnameType"] == "resource-name" {
        let suffix = aws_mock::ec2_catalog::private_dns_suffix(region);
        instance["privateDnsName"] = json!(format!("{}.{suffix}", text(instance, "instanceId")));
    } else if !ip.is_empty() {
        instance["privateDnsName"] = json!(private_dns(ip, region));
    }
    instance["privateDnsNameOptions"] = options;
}

pub(super) fn modify(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let id = required(input, "InstanceId")?;
    let mut instance = load(db, ctx, "instance", id)?;
    let state = text(&instance["instanceState"], "name");
    if !matches!(state, "running" | "stopped") {
        return Err(Error::new(
            "IncorrectInstanceState",
            "Instance must be running or stopped",
        ));
    }
    let kind = input["PrivateDnsHostnameType"].as_str();
    let a = input["EnableResourceNameDnsARecord"].as_str();
    let aaaa = input["EnableResourceNameDnsAAAARecord"].as_str();
    if kind.is_none() && a.is_none() && aaaa.is_none() {
        return Err(Error::new(
            "MissingParameter",
            "Specify a private DNS option",
        ));
    }
    let previous = &instance["privateDnsNameOptions"];
    let updated = options(previous, kind, a, aaaa)?;
    if state == "running"
        && kind.is_some_and(|k| k != previous["hostnameType"].as_str().unwrap_or("ip-name"))
    {
        return Err(Error::new(
            "IncorrectInstanceState",
            "Stop the instance before changing hostname type",
        ));
    }
    apply(&mut instance, &ctx.region, updated);
    save(db, ctx, "instance", id, &instance)?;
    Ok(json!({"return":true}))
}
