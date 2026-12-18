use super::*;

fn name<'a>(ctx: &Context, value: &'a str) -> Result<&'a str, Error> {
    let prefix = format!(
        "arn:{}:lambda:{}:{}:capacity-provider:",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    let value = if value.starts_with("arn:") {
        value
            .strip_prefix(&prefix)
            .ok_or_else(|| not_found("Capacity provider not found"))?
    } else {
        value
    };
    if value.is_empty()
        || value.len() > 140
        || !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
    {
        return Err(invalid("Invalid capacity provider name"));
    }
    Ok(value)
}

pub(super) fn load(db: &Connection, ctx: &Context, value: &str) -> Result<Value, Error> {
    let name = name(ctx, value)?;
    let document: String = db.query_row("SELECT document FROM lambda_capacity_providers WHERE account=?1 AND region=?2 AND name=?3", params![ctx.account, ctx.region, name], |r| r.get(0)).optional()?.ok_or_else(|| not_found("Capacity provider not found"))?;
    Ok(serde_json::from_str(&document)?)
}

fn validate(input: &Value) -> Result<(), Error> {
    if let Some(tags) = input.get("PropagateTags") {
        if !tags.is_object()
            || tags
                .get("Mode")
                .is_some_and(|v| !matches!(v.as_str(), Some("None" | "Explicit")))
        {
            return Err(invalid("Invalid tag propagation mode"));
        }
        if let Some(tags) = tags.get("ExplicitTags") {
            validate_tags(tags)?;
        }
    }
    if let Some(req) = input.get("InstanceRequirements") {
        if !req.is_object()
            || req
                .get("Architectures")
                .is_some_and(|v| v != &json!(["x86_64"]) && v != &json!(["arm64"]))
            || ["AllowedInstanceTypes", "ExcludedInstanceTypes"]
                .iter()
                .any(|k| {
                    req.get(k).is_some_and(|v| {
                        v.as_array()
                            .is_none_or(|a| a.len() > 400 || a.iter().any(|v| !v.is_string()))
                    })
                })
            || req.get("AllowedInstanceTypes").is_some()
                && req.get("ExcludedInstanceTypes").is_some()
        {
            return Err(invalid("Invalid instance requirements"));
        }
    }
    if let Some(level) = input["TelemetryConfig"]["LoggingConfig"].get("SystemLogLevel")
        && !matches!(level.as_str(), Some("DEBUG" | "INFO" | "WARN"))
    {
        return Err(invalid("Invalid system log level"));
    }
    if let Some(config) = input.get("CapacityProviderScalingConfig") {
        if let Some(policies) = config.get("ScalingPolicies") {
            let policies = policies
                .as_array()
                .filter(|v| (1..=10).contains(&v.len()))
                .ok_or_else(|| invalid("Invalid scaling policies"))?;
            for policy in policies {
                if !matches!(
                    policy["PredefinedMetricType"].as_str(),
                    Some(
                        "LambdaCapacityProviderAverageCPUUtilization"
                            | "LambdaCapacityProviderAverageGPUUtilization"
                    )
                ) || policy["TargetValue"]
                    .as_f64()
                    .is_none_or(|v| !(0.0..=100.0).contains(&v))
                {
                    return Err(invalid("Invalid target tracking scaling policy"));
                }
            }
        }
        if !config.is_object()
            || config
                .get("MaxVCpuCount")
                .is_some_and(|v| v.as_u64().is_none_or(|v| !(2..=15000).contains(&v)))
            || config
                .get("ScalingMode")
                .is_some_and(|v| !matches!(v.as_str(), Some("Auto" | "Manual")))
        {
            return Err(invalid("Invalid CapacityProviderScalingConfig"));
        }
    }
    Ok(())
}

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    method: &Method,
    parts: &[String],
    uri: &Uri,
    query: &std::collections::BTreeMap<String, String>,
    input: &Value,
) -> Result<Response, Error> {
    if parts.get(1).is_some_and(|v| v == "tags") && parts.len() == 3 {
        let provider = load(db, ctx, &parts[2])?;
        let name = name(
            ctx,
            provider["CapacityProviderArn"]
                .as_str()
                .expect("provider ARN"),
        )?;
        let raw: String = db.query_row(
            "SELECT tags FROM lambda_capacity_providers WHERE account=?1 AND region=?2 AND name=?3",
            params![ctx.account, ctx.region, name],
            |r| r.get(0),
        )?;
        let mut tags: Value = serde_json::from_str(&raw)?;
        match *method {
            Method::GET => return Ok(axum::Json(json!({"Tags":tags})).into_response()),
            Method::POST => {
                validate_tags(&input["Tags"])?;
                tags.as_object_mut()
                    .expect("tags")
                    .extend(input["Tags"].as_object().expect("validated tags").clone());
                validate_tags(&tags)?;
            }
            Method::DELETE => {
                if !query.contains_key("tagKeys") {
                    return Err(invalid("tagKeys is required"));
                }
                for (_, key) in
                    url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
                        .filter(|(k, _)| k == "tagKeys")
                {
                    tags.as_object_mut().expect("tags").remove(key.as_ref());
                }
            }
            _ => return Err(Error::unsupported("Capacity provider tags method")),
        }
        db.execute("UPDATE lambda_capacity_providers SET tags=?4 WHERE account=?1 AND region=?2 AND name=?3", params![ctx.account,ctx.region,name,tags.to_string()])?;
        return Ok(StatusCode::NO_CONTENT.into_response());
    }
    if parts.get(1).is_none_or(|v| v != "capacity-providers") {
        return Err(Error::unsupported("Capacity provider path"));
    }
    if parts.len() == 2 && *method == Method::POST {
        let name = name(ctx, required(input, "CapacityProviderName")?)?;
        for (field, min, max) in [("SubnetIds", 1, 16), ("SecurityGroupIds", 0, 5)] {
            if input["VpcConfig"][field].as_array().is_none_or(|v| {
                v.len() < min
                    || v.len() > max
                    || v.iter().any(|v| v.as_str().is_none_or(str::is_empty))
            }) {
                return Err(invalid("Invalid capacity provider VpcConfig"));
            }
        }
        required(
            &input["PermissionsConfig"],
            "CapacityProviderOperatorRoleArn",
        )?;
        validate(input)?;
        let tags = input.get("Tags").cloned().unwrap_or_else(|| json!({}));
        validate_tags(&tags)?;
        if load(db, ctx, name).is_ok() {
            return Err(conflict("Capacity provider already exists"));
        }
        let mut document = json!({"CapacityProviderArn":format!("arn:{}:lambda:{}:{}:capacity-provider:{name}",ctx.partition(),ctx.region,ctx.account),"State":"Active","LastModified":chrono::Utc::now().format("%Y-%m-%dT%H:%M:%S%.3f+0000").to_string()});
        for field in [
            "VpcConfig",
            "PermissionsConfig",
            "InstanceRequirements",
            "CapacityProviderScalingConfig",
            "KmsKeyArn",
            "PropagateTags",
            "TelemetryConfig",
        ] {
            if let Some(value) = input.get(field) {
                document[field] = value.clone();
            }
        }
        db.execute("INSERT INTO lambda_capacity_providers(account,region,name,document,tags) VALUES(?1,?2,?3,?4,?5)", params![ctx.account,ctx.region,name,document.to_string(),tags.to_string()])?;
        return Ok((
            StatusCode::ACCEPTED,
            axum::Json(json!({"CapacityProvider":document})),
        )
            .into_response());
    }
    if *method == Method::GET
        && (parts.len() == 2 || (parts.len() == 4 && parts[3] == "function-versions"))
    {
        if query.get("MaxItems").is_some_and(|v| {
            v.parse::<usize>()
                .ok()
                .is_none_or(|v| !(1..=50).contains(&v))
        }) {
            return Err(invalid("MaxItems must be between 1 and 50"));
        }
        let mut values = Vec::new();
        let mut result;
        if parts.len() == 2 {
            if query.get("State").is_some_and(|v| {
                !matches!(v.as_str(), "Pending" | "Active" | "Failed" | "Deleting")
            }) {
                return Err(invalid("Invalid capacity provider State"));
            }
            let mut statement = db.prepare("SELECT document FROM lambda_capacity_providers WHERE account=?1 AND region=?2 ORDER BY name")?;
            for row in
                statement.query_map(params![ctx.account, ctx.region], |r| r.get::<_, String>(0))?
            {
                let document: Value = serde_json::from_str(&row?)?;
                if query
                    .get("State")
                    .is_none_or(|state| document["State"] == state.as_str())
                {
                    values.push(document);
                }
            }
            result = page(values, "CapacityProviders", query)?;
        } else {
            let provider = load(db, ctx, &parts[2])?;
            let arn = provider["CapacityProviderArn"]
                .as_str()
                .expect("provider ARN");
            let mut statement = db.prepare("SELECT configuration FROM lambda_functions WHERE account=?1 AND region=?2 AND version!='$LATEST' AND json_extract(configuration,'$.CapacityProviderConfig.LambdaManagedInstancesCapacityProviderConfig.CapacityProviderArn')=?3 ORDER BY name,version")?;
            for row in statement.query_map(params![ctx.account, ctx.region, arn], |r| {
                r.get::<_, String>(0)
            })? {
                let config: Value = serde_json::from_str(&row?)?;
                values.push(json!({"FunctionArn":config["FunctionArn"],"State":config["State"]}));
            }
            result = page(values, "FunctionVersions", query)?;
            result["CapacityProviderArn"] = json!(arn);
        }
        return Ok(axum::Json(result).into_response());
    }
    if parts.len() != 3 {
        return Err(Error::unsupported("Capacity provider path"));
    }
    let mut document = load(db, ctx, &parts[2])?;
    let name = name(ctx, &parts[2])?;
    match *method {
        Method::GET => Ok(axum::Json(json!({"CapacityProvider":document})).into_response()),
        Method::PUT => {
            validate(input)?;
            for field in [
                "CapacityProviderScalingConfig",
                "PropagateTags",
                "TelemetryConfig",
            ] {
                if let Some(value) = input.get(field) {
                    document[field] = value.clone();
                }
            }
            document["LastModified"] = json!(
                chrono::Utc::now()
                    .format("%Y-%m-%dT%H:%M:%S%.3f+0000")
                    .to_string()
            );
            db.execute("UPDATE lambda_capacity_providers SET document=?4 WHERE account=?1 AND region=?2 AND name=?3", params![ctx.account,ctx.region,name,document.to_string()])?;
            Ok((
                StatusCode::ACCEPTED,
                axum::Json(json!({"CapacityProvider":document})),
            )
                .into_response())
        }
        Method::DELETE => {
            let used: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM lambda_functions WHERE account=?1 AND region=?2 AND json_extract(configuration,'$.CapacityProviderConfig.LambdaManagedInstancesCapacityProviderConfig.CapacityProviderArn')=?3)",params![ctx.account,ctx.region,document["CapacityProviderArn"].as_str()], |r| r.get(0))?;
            if used {
                return Err(conflict("Capacity provider is in use by a function"));
            }
            db.execute(
                "DELETE FROM lambda_capacity_providers WHERE account=?1 AND region=?2 AND name=?3",
                params![ctx.account, ctx.region, name],
            )?;
            document["State"] = json!("Deleting");
            Ok((
                StatusCode::ACCEPTED,
                axum::Json(json!({"CapacityProvider":document})),
            )
                .into_response())
        }
        _ => Err(Error::unsupported("Capacity provider method")),
    }
}
