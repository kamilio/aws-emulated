use super::*;

pub(super) fn bind(db: &Connection, ctx: &Context, binding: &Value) -> Result<(), Error> {
    let settings = &binding["LambdaManagedInstancesCapacityProviderConfig"];
    let arn = required(settings, "CapacityProviderArn")?;
    let provider = capacity::load(db, ctx, arn)?;
    if provider["CapacityProviderArn"] != arn
        || settings
            .get("PerExecutionEnvironmentMaxConcurrency")
            .is_some_and(|n| n.as_u64().is_none_or(|n| !(1..=1600).contains(&n)))
        || settings
            .get("ExecutionEnvironmentMemoryGiBPerVCpu")
            .is_some_and(|n| n.as_f64().is_none_or(|n| !(2.0..=8.0).contains(&n)))
    {
        return Err(invalid("Invalid managed instance configuration"));
    }
    Ok(())
}

pub(super) fn managed(
    db: &Connection,
    ctx: &Context,
    name: &str,
    version: &str,
) -> Result<bool, Error> {
    db.query_row("SELECT json_type(configuration,'$.CapacityProviderConfig') IS NOT NULL FROM lambda_functions
        WHERE account=?1 AND region=?2 AND name=?3 AND version=?4",
        params![ctx.account,ctx.region,name,version],|r|r.get(0)).optional()?.ok_or_else(||not_found("Function version not found"))
}

pub(super) fn get(
    db: &Connection,
    ctx: &Context,
    name: &str,
    version: &str,
) -> Result<Value, Error> {
    let raw:Option<String>=db.query_row("SELECT document FROM lambda_scaling WHERE account=?1 AND region=?2 AND name=?3 AND version=?4",
        params![ctx.account,ctx.region,name,version],|r|r.get(0)).optional()?;
    Ok(match raw {
        Some(doc) => serde_json::from_str(&doc)?,
        None => json!({"MinExecutionEnvironments":3}),
    })
}

pub(super) fn state(config: &Value) -> &'static str {
    if config["MaxExecutionEnvironments"] == 0 {
        "Deactivated"
    } else {
        "Active"
    }
}

pub(super) fn handle(
    db: &mut Connection,
    ctx: &Context,
    method: &Method,
    raw: &str,
    query: &std::collections::BTreeMap<String, String>,
    input: &Value,
) -> Result<Response, Error> {
    let version = query
        .get("Qualifier")
        .ok_or_else(|| invalid("Qualifier is required"))?;
    if version != "$LATEST.PUBLISHED"
        && (version.is_empty() || !version.bytes().all(|b| b.is_ascii_digit()))
    {
        return Err(invalid("Scaling requires a published version"));
    }
    let (name, version) = resolve(ctx, raw, Some(version))?;
    if !managed(db, ctx, &name, &version)? {
        return Err(invalid("Function does not use managed instances"));
    }
    if method == Method::GET {
        let config = get(db, ctx, &name, &version)?;
        return Ok(axum::Json(json!({"FunctionArn":function_arn(ctx,&name,&version),"AppliedFunctionScalingConfig":config,"RequestedFunctionScalingConfig":config})).into_response());
    }
    if method != Method::PUT {
        return Err(Error::unsupported("Lambda scaling method"));
    }
    let mut config = input
        .get("FunctionScalingConfig")
        .cloned()
        .unwrap_or(json!({}));
    let obj = config
        .as_object_mut()
        .ok_or_else(|| invalid("Expected a scaling configuration"))?;
    obj.entry("MinExecutionEnvironments").or_insert(json!(3));
    for (key, value) in obj.iter() {
        if !matches!(
            key.as_str(),
            "MinExecutionEnvironments" | "MaxExecutionEnvironments"
        ) || value.as_u64().is_none_or(|n| n > 15000)
        {
            return Err(invalid("Invalid execution environment limit"));
        }
    }
    if let Some(max) = config["MaxExecutionEnvironments"].as_u64()
        && config["MinExecutionEnvironments"].as_u64().unwrap() > max
    {
        return Err(invalid("Minimum execution environments exceeds maximum"));
    }
    let state = state(&config);
    let tx = db.transaction()?;
    tx.execute(
        "INSERT INTO lambda_scaling(account,region,name,version,document) VALUES(?1,?2,?3,?4,?5)
        ON CONFLICT(account,region,name,version) DO UPDATE SET document=excluded.document",
        params![ctx.account, ctx.region, name, version, config.to_string()],
    )?;
    tx.execute(
        "UPDATE lambda_functions SET configuration=json_set(configuration,'$.State',?5)
        WHERE account=?1 AND region=?2 AND name=?3 AND version=?4",
        params![ctx.account, ctx.region, name, version, state],
    )?;
    tx.commit()?;
    Ok((
        StatusCode::ACCEPTED,
        axum::Json(json!({"FunctionState":state})),
    )
        .into_response())
}
