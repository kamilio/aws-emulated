use super::*;

pub(super) fn load(db: &Connection, ctx: &Context, name: &str) -> Result<Value, Error> {
    let document: String = db
        .query_row(
            "SELECT document FROM apigateway_domains WHERE account=?1 AND region=?2 AND name=?3",
            params![ctx.account, ctx.region, name],
            |r| r.get(0),
        )
        .optional()?
        .ok_or_else(missing)?;
    Ok(serde_json::from_str(&document)?)
}

// The two control planes expose the same configuration with different names.
fn fields(endpoint: &str) -> [(&'static str, &'static str); 5] {
    let edge = endpoint == "EDGE";
    [
        (
            "certificateArn",
            if edge {
                "certificateArn"
            } else {
                "regionalCertificateArn"
            },
        ),
        (
            "certificateName",
            if edge {
                "certificateName"
            } else {
                "regionalCertificateName"
            },
        ),
        (
            "apiGatewayDomainName",
            if edge {
                "distributionDomainName"
            } else {
                "regionalDomainName"
            },
        ),
        (
            "hostedZoneId",
            if edge {
                "distributionHostedZoneId"
            } else {
                "regionalHostedZoneId"
            },
        ),
        (
            "ownershipVerificationCertificateArn",
            "ownershipVerificationCertificateArn",
        ),
    ]
}

fn rest(value: &Value) -> Value {
    let mut result = json!({"domainName":value["domainName"],"domainNameArn":value["domainNameArn"],"tags":value.get("tags").cloned().unwrap_or(json!({}))});
    result["routingMode"] = json!(match value["routingMode"].as_str() {
        Some("ROUTING_RULE_ONLY") => "ROUTING_RULE_ONLY",
        Some("ROUTING_RULE_THEN_API_MAPPING") => "ROUTING_RULE_THEN_BASE_PATH_MAPPING",
        _ => "BASE_PATH_MAPPING_ONLY",
    });
    let config = &value["domainNameConfigurations"][0];
    let endpoint = config["endpointType"].as_str().unwrap_or("REGIONAL");
    result["endpointConfiguration"] = json!({"types":[endpoint]});
    if let Some(ip) = config.get("ipAddressType") {
        result["endpointConfiguration"]["ipAddressType"] = ip.clone();
    }
    result["securityPolicy"] = config
        .get("securityPolicy")
        .cloned()
        .unwrap_or(json!("TLS_1_2"));
    result["domainNameStatus"] = config
        .get("domainNameStatus")
        .cloned()
        .unwrap_or(json!("AVAILABLE"));
    for (source, target) in fields(endpoint) {
        if let Some(field) = config.get(source) {
            result[target] = field.clone();
        }
    }
    for key in ["domainNameStatusMessage", "certificateUploadDate"] {
        if let Some(field) = config.get(key) {
            result[key] = field.clone();
        }
    }
    for key in ["mutualTlsAuthentication", "endpointAccessMode"] {
        if let Some(field) = value.get(key) {
            result[key] = field.clone();
        }
    }
    result
}

fn convert(ctx: &Context, input: &Value, value: &mut Value) -> Result<(), Error> {
    for key in [
        "certificateBody",
        "certificatePrivateKey",
        "certificateChain",
    ] {
        if input.get(key).is_some() {
            return Err(Error::unsupported("Raw certificate imports"));
        }
    }
    for key in ["policy", "managementPolicy"] {
        if input.get(key).is_some() {
            return Err(Error::unsupported("Private custom domains"));
        }
    }
    let name = required(input, "domainName")?;
    if name.len() > 253
        || !name.contains('.')
        || !name
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"-.*".contains(&c))
    {
        return Err(invalid("Invalid domain name"));
    }
    if input
        .get("endpointConfiguration")
        .is_some_and(|v| !v.is_object())
    {
        return Err(invalid("Invalid endpoint configuration"));
    }
    for key in ["routingMode", "securityPolicy"] {
        if input.get(key).is_some_and(|v| !v.is_string()) {
            return Err(invalid(format!("Invalid {key}")));
        }
    }
    let types = &input["endpointConfiguration"]["types"];
    let endpoint = if types.is_null() {
        "EDGE"
    } else {
        let types = types
            .as_array()
            .filter(|v| v.len() == 1)
            .ok_or_else(|| invalid("Exactly one endpoint type is required"))?;
        types[0]
            .as_str()
            .ok_or_else(|| invalid("Invalid endpoint type"))?
    };
    if endpoint == "PRIVATE"
        || input["endpointConfiguration"]
            .get("vpcEndpointIds")
            .is_some()
    {
        return Err(Error::unsupported("Private custom domains"));
    }
    if !matches!(endpoint, "REGIONAL" | "EDGE") {
        return Err(invalid("Invalid endpoint type"));
    }
    let mode = match input["routingMode"]
        .as_str()
        .unwrap_or("BASE_PATH_MAPPING_ONLY")
    {
        "BASE_PATH_MAPPING_ONLY" => "API_MAPPING_ONLY",
        "ROUTING_RULE_ONLY" => "ROUTING_RULE_ONLY",
        "ROUTING_RULE_THEN_BASE_PATH_MAPPING" => "ROUTING_RULE_THEN_API_MAPPING",
        _ => return Err(invalid("Invalid routing mode")),
    };
    let policy = input["securityPolicy"].as_str().unwrap_or("TLS_1_2");
    if !matches!(
        policy,
        "TLS_1_0"
            | "TLS_1_2"
            | "SecurityPolicy_TLS13_1_3_2025_09"
            | "SecurityPolicy_TLS13_1_3_FIPS_2025_09"
            | "SecurityPolicy_TLS13_1_2_PFS_PQ_2025_09"
            | "SecurityPolicy_TLS13_1_2_FIPS_PQ_2025_09"
            | "SecurityPolicy_TLS13_1_2_FIPS_PFS_PQ_2025_09"
            | "SecurityPolicy_TLS13_1_2_Ext2_PQ_2025_09"
            | "SecurityPolicy_TLS13_1_2_Ext2_FIPS_PQ_2025_09"
            | "SecurityPolicy_TLS13_1_2_PQ_2025_09"
            | "SecurityPolicy_TLS13_1_2_2021_06"
            | "SecurityPolicy_TLS13_2025_EDGE"
            | "SecurityPolicy_TLS12_PFS_2025_EDGE"
            | "SecurityPolicy_TLS12_2018_EDGE"
    ) {
        return Err(invalid("Invalid security policy"));
    }
    let mut config =
        json!({"endpointType":endpoint,"securityPolicy":policy,"domainNameStatus":"AVAILABLE"});
    for (target, source) in fields(endpoint) {
        if let Some(field) = input.get(source) {
            if !field.is_string() {
                return Err(invalid(format!("Invalid {source}")));
            }
            config[target] = field.clone();
        }
    }
    if let Some(ip) = input["endpointConfiguration"].get("ipAddressType") {
        if !matches!(ip.as_str(), Some("ipv4" | "dualstack")) {
            return Err(invalid("Invalid IP address type"));
        }
        config["ipAddressType"] = ip.clone();
    }
    value["domainName"] = json!(name);
    value["domainNameArn"] = json!(format!(
        "arn:{}:apigateway:{}::/domainnames/{name}",
        ctx.partition(),
        ctx.region
    ));
    value["apiMappingSelectionExpression"] = json!("$request.basepath");
    value["routingMode"] = json!(mode);
    value["domainNameConfigurations"] = json!([config]);
    let tags = input.get("tags").cloned().unwrap_or(json!({}));
    validation::tags(&tags)?;
    value["tags"] = tags;
    if let Some(tls) = input.get("mutualTlsAuthentication") {
        if !tls.is_object()
            || tls.as_object().expect("object").iter().any(|(key, field)| {
                !matches!(
                    key.as_str(),
                    "truststoreUri" | "truststoreVersion" | "truststoreWarnings"
                ) || (key != "truststoreWarnings" && !field.is_string())
            })
        {
            return Err(invalid("Invalid mutual TLS authentication"));
        }
        value["mutualTlsAuthentication"] = tls.clone();
    } else {
        value
            .as_object_mut()
            .expect("domain")
            .remove("mutualTlsAuthentication");
    }
    if let Some(mode) = input.get("endpointAccessMode") {
        if !matches!(mode.as_str(), Some("BASIC" | "STRICT")) {
            return Err(invalid("Invalid endpoint access mode"));
        }
        value["endpointAccessMode"] = mode.clone();
    }
    Ok(())
}

fn patch(value: &mut Value, input: &Value) -> Result<(), Error> {
    for op in input["patchOperations"]
        .as_array()
        .ok_or_else(|| invalid("patchOperations is required"))?
    {
        let path = required(op, "path")?;
        let action = required(op, "op")?;
        if matches!(
            path,
            "/certificateBody" | "/certificatePrivateKey" | "/certificateChain"
        ) {
            return Err(Error::unsupported("Raw certificate imports"));
        }
        let scalar = matches!(
            path,
            "/certificateArn"
                | "/certificateName"
                | "/regionalCertificateArn"
                | "/regionalCertificateName"
                | "/ownershipVerificationCertificateArn"
                | "/securityPolicy"
                | "/routingMode"
                | "/endpointAccessMode"
        );
        if scalar && action == "replace" {
            value[&path[1..]] = json!(required(op, "value")?);
        } else if path == "/endpointConfiguration/types" && action == "replace" {
            value["endpointConfiguration"]["types"] = json!([required(op, "value")?]);
        } else if path == "/endpointConfiguration/ipAddressType" && action == "replace" {
            value["endpointConfiguration"]["ipAddressType"] = json!(required(op, "value")?);
        } else if matches!(
            path,
            "/mutualTlsAuthentication/truststoreUri" | "/mutualTlsAuthentication/truststoreVersion"
        ) {
            let key = path.rsplit('/').next().expect("path");
            match action {
                "replace" => {
                    if value.get("mutualTlsAuthentication").is_none() {
                        value["mutualTlsAuthentication"] = json!({});
                    }
                    value["mutualTlsAuthentication"][key] = json!(required(op, "value")?);
                }
                "remove" => {
                    if let Some(tls) = value["mutualTlsAuthentication"].as_object_mut() {
                        tls.remove(key);
                    }
                }
                _ => return Err(Error::unsupported("Domain patch operation")),
            }
        } else {
            return Err(Error::unsupported(&format!("Domain patch {action} {path}")));
        }
    }
    Ok(())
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
        if *method == Method::GET {
            let mut stmt = db.prepare("SELECT document FROM apigateway_domains WHERE account=?1 AND region=?2 ORDER BY name")?;
            let values = stmt
                .query_map(params![ctx.account, ctx.region], |r| r.get::<_, String>(0))?
                .map(|row| Ok(rest(&serde_json::from_str::<Value>(&row?)?)))
                .collect::<Result<Vec<_>, Error>>()?;
            return Ok((StatusCode::OK, page_by(ctx, uri, values, "domainName")?));
        }
        if *method != Method::POST {
            return Err(missing());
        }
        let name = required(input, "domainName")?;
        let mut value = json!({});
        convert(ctx, input, &mut value)?;
        if db.execute("INSERT INTO apigateway_domains(account,region,name,document) VALUES(?1,?2,?3,?4) ON CONFLICT(account,region,name) DO NOTHING",params![ctx.account,ctx.region,name,value.to_string()])? == 0 {
            return Err(conflict("Domain name already exists"));
        }
        return Ok((StatusCode::CREATED, rest(&value)));
    }
    if p.len() != 2 {
        return Err(missing());
    }
    let name = p[1];
    let mut value = load(db, ctx, name)?;
    match *method {
        Method::GET => Ok((StatusCode::OK, rest(&value))),
        Method::PATCH => {
            let mut updated = rest(&value);
            patch(&mut updated, input)?;
            convert(ctx, &updated, &mut value)?;
            db.execute("UPDATE apigateway_domains SET document=?4 WHERE account=?1 AND region=?2 AND name=?3",params![ctx.account,ctx.region,name,value.to_string()])?;
            Ok((StatusCode::OK, rest(&value)))
        }
        Method::DELETE => {
            db.execute(
                "DELETE FROM apigateway_domains WHERE account=?1 AND region=?2 AND name=?3",
                params![ctx.account, ctx.region, name],
            )?;
            Ok((StatusCode::ACCEPTED, json!({})))
        }
        _ => Err(missing()),
    }
}
